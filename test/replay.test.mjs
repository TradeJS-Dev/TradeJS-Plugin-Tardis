import test from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { gzipSync } from 'node:zlib';
import * as api from '@tradejs/plugin-tardis';
import {
  day,
  symbol,
  t0,
  terms,
  order,
  quote,
  digest,
  file,
  fixture,
} from './fixtures.mjs';

test('ships only the two execution datasets through ESM and CommonJS', () => {
  for (const mod of [
    api,
    createRequire(import.meta.url)('@tradejs/plugin-tardis'),
  ]) {
    assert.deepEqual(
      mod.dataProviderEntries[0].datasets.map((d) => [d.id, d.kind]),
      [
        ['tardis.bookL2', 'execution'],
        ['tardis.trades', 'execution'],
      ],
    );
    assert.equal(mod.observeInputs, undefined);
    assert.equal(typeof mod.replayExecution, 'function');
  }
});
test('plans explicit days, previous snapshot, verified terms and budgets before IO', async () => {
  const part = { contract: terms, day, stream: 'bookL2', maxBytes: 20000 };
  const spec = {
    files: [part],
    previousBook: { ...part, day: day - 86400000 },
    maxBytes: 40000,
    maxRequests: 4,
    availableBytes: 40000,
    storageAllowed: true,
  };
  const plan = api.planCollection(spec);
  assert.deepEqual(
    plan.jobs.map((j) => j.from),
    [day - 86400000, day],
  );
  for (const override of [
    { storageAllowed: false },
    { maxBytes: 39999 },
    { availableBytes: 0 },
    { maxRequests: 3 },
    { files: [part, part] },
    { previousBook: part },
  ])
    assert.throws(() => api.planCollection({ ...spec, ...override }));
  const f = fixture();
  for (const overrides of [
    { symbol: 'ETHUSDC' },
    { symbol: 'ETHUSD' },
    { listedAt: day + 1 },
    { amountStep: 0 },
    { validTo: day + 100 },
    { amountUnit: 'quote' },
    { storageAllowed: false },
    { evidence: '' },
    { maxBytes: 99999999 },
    { gapsUs: '1' },
  ])
    await assert.rejects(f.ingest(file(quote()), 'bookL2', day, overrides));
  assert.equal(f.requests.length, 0);
});
test('walks only visible depth and separates partial fills, baseline and fee', async () => {
  const f = fixture();
  const source = file(quote());
  const partition = await f.ingest(source);
  assert.equal(partition.sha256, digest(source));
  assert.equal(partition.minExchangeUs, t0 + 70);
  assert.equal(partition.maxLocalUs, t0 + 100);
  assert.equal(partition.rows, 3);
  assert.deepEqual(f.requests[0], {
    resource: 'sample',
    file: { day, symbol },
    query: {},
  });
  const full = await f.fill();
  assert.equal(full.averagePrice, 101);
  assert.equal(full.fee, 0.303);
  assert.equal(full.costs.beforeSend, 3);
  assert.equal(full.costs.depth, 3);
  assert.equal(full.costs.total, 6.303);
  assert.equal(full.costs.baseline, 3.3);
  assert.equal(full.status, 'filled');
  const partial = await f.fill({ quantity: 4 });
  assert.equal(partial.averagePrice, 101);
  assert.equal(partial.filled, 3);
  assert.equal(partial.remainder, 1);
  assert.equal(partial.status, 'partial');
  assert.equal(partial.fee, full.fee);
  assert.equal(partial.activity.tradesCovered, false);
  assert.equal(partial.activity.tradeCount, null);
  await assert.rejects(f.fill({ quantity: 0.001 }));
  for (const change of [
    { side: 'long' },
    { feeBps: -1 },
    { feedDelayUs: -1 },
    { quantity: Infinity },
    { networkDelayUs: NaN },
  ])
    await assert.rejects(f.fill(change));
  await assert.rejects(f.run({}, { orders: [order, order] }));
});
test('sell uses descending bids and includes only updates delivered in time', async () => {
  const f = fixture();
  await f.ingest(
    file([
      ...quote(),
      [t0 + 100, true, 'bid', 98, 1],
      [t0 + 106, false, 'bid', 99, 2],
      [t0 + 110, false, 'bid', 99, 0],
    ]),
  );
  const a = await f.fill({ side: 'sell', feedDelayUs: 2 });
  assert.equal(a.averagePrice, 296 / 3);
  assert.equal(a.remainder, 0);
  assert.equal(a.costs.depth, 1);
  const b = await f.fill({ side: 'sell' });
  assert.equal(b.averagePrice, 98);
  assert.equal(b.costs.inTransit, 1);
  assert.equal(b.remainder, 2);
});
test('groups by exact receive time, keeps row order, and never depletes twice on trade', async () => {
  const f = fixture();
  await f.ingest(
    file([
      ...quote(),
      [t0 + 101, false, 'bid', 101, 5],
      [t0 + 101, false, 'ask', 100, 0],
      [t0 + 110, false, 'ask', 103, 2],
    ]),
  );
  await f.ingest(file([[t0 + 110, 'a', 'buy', 103, 1]], 'trades'), 'trades');
  const r = await f.fill();
  assert.equal(r.averagePrice, 103);
  assert.equal(r.filled, 2);
  assert.equal(r.activity.tradeCount, 1);
  assert.equal(r.activity.orderUncertain, true);
  const read = () =>
    Array.fromAsync(
      api.readExecutionRows(f.archive, 'bookL2', symbol, t0 + 100, t0 + 110),
    );
  const changes = await read();
  assert.deepEqual(
    changes.map((r) => r.line),
    [1, 2, 3, 4, 5],
  );
  assert.deepEqual(
    changes.map((r) => r.availableAt),
    [day + 1, day + 1, day + 1, day + 1, day + 1],
  );
  assert.equal(changes.at(-1).localUs, t0 + 101);
  assert.deepEqual(await read(), changes);
  assert.equal((await f.fill({ networkDelayUs: 3 })).filled, 1);
});
test('suppresses missing, crossed, incomplete and interrupted books until a full reset', async () => {
  const f = fixture();
  const rows = [
    [t0 + 1, false, 'ask', 100, 5],
    ...quote(),
    [t0 + 120, false, 'bid', 101, 1],
    [t0 + 130, false, 'bid', 101, 0],
    [t0 + 140, true, 'ask', 106, 2],
    ...quote(t0 + 150, 102),
    ...quote(t0 + 200, 101),
  ];
  const part = await f.ingest(file(rows), 'bookL2', day, {
    gapsUs: String(t0 + 180),
  });
  assert.deepEqual(
    part.gaps.map((g) => g.reason),
    [
      'missing-snapshot',
      'crossed-book',
      'incomplete-snapshot',
      'confirmed-gap',
    ],
  );
  const at = (n) => f.fill({ signalUs: t0 + n - 5 });
  for (const n of [99, 120, 130, 140, 180, 199])
    assert.equal((await at(n)).status, 'unavailable');
  assert.equal((await at(110)).best, 100);
  assert.equal((await at(150)).best, 102);
  assert.equal((await at(200)).best, 101);
});
test('continues a UTC boundary only when the previous book was explicitly included', async () => {
  const f = fixture(),
    start = day - 86400000;
  await f.ingest(
    file([[t0 + 1, false, 'ask', 100, 1], ...quote(t0 + 500, 102)]),
  );
  assert.equal((await f.fill()).status, 'unavailable');
  await f.ingest(file(quote(t0 - 30)), 'bookL2', start);
  assert.equal(f.requests.at(-1).resource, 'licensed');
  assert.equal((await f.fill()).status, 'unavailable');
  const fromYesterday = await f.fill({}, { previousDay: true });
  assert.equal(fromYesterday.filled, 2);
  assert.equal(fromYesterday.averagePrice, 101.5);
  assert.equal((await f.fill({ signalUs: t0 + 500 })).best, 102);
});
test('restores a timed checkpoint exactly and detects a damaged index or block', async () => {
  const f = fixture(),
    later = t0 + 900000000;
  const p = await f.ingest(
    file([
      ...quote(),
      [later, false, 'ask', 100, 1],
      [later + 1, false, 'ask', 103, 0],
    ]),
  );
  assert.equal(p.blocks, 2);
  const req = { signalUs: later + 10 };
  const full = await f.fill(req, { sequential: true });
  assert.equal(full.filled, 1);
  assert.deepEqual(await f.fill(req), full);
  const index = JSON.parse(f.objects.get(p.indexSha256));
  f.objects.delete(index.blocks[0].sha256);
  assert.deepEqual(await f.fill(req), full);
  await assert.rejects(f.fill(req, { sequential: true }), /Missing/);
  f.objects.set(index.blocks[1].sha256, Buffer.from('bad'));
  await assert.rejects(f.fill(req), /checksum/);
  f.objects.set(p.indexSha256, Buffer.from('bad'));
  await assert.rejects(f.fill(req), /checksum/);
});
test('rejects broken streams, schema mismatch, wrong days, invalid ticks and reordering', async () => {
  const f = fixture(),
    valid = file(quote());
  for (const bytes of [
    valid.subarray(0, -2),
    gzipSync('invalid\n'),
    file(quote(), 'trades'),
    file(quote(), 'bookL2', 'ETHUSDC'),
    file([]),
    file(quote(t0 - 1)),
    file([...quote(), [t0 + 99, false, 'ask', 100, 0]]),
    ...[
      [false, 'ask', 100, -1],
      [true, 'other', 123, 1],
      [true, 'ask', 100.001, 1],
      [false, 'bid', 0, 2],
    ].map((r) => file([[t0 + 1, ...r]])),
  ])
    await assert.rejects(f.ingest(bytes));
  await assert.rejects(
    f.ingest(valid, 'bookL2', day, { expectedSha256: '0'.repeat(64) }),
    /checksum/,
  );
  assert.equal(f.catalog.size, 0);
});
