// Synthetic 24h throughput check. Run each load separately in a fresh process.
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { Readable } from 'node:stream';
import { createGzip } from 'node:zlib';
import { dataProviderEntries, replayExecution } from '@tradejs/plugin-tardis';
import { day, t0, order, params, snapshot, symbol } from './fixtures.mjs';

const multiple = Number(process.argv[2]);
if (![1, 5].includes(multiple))
  throw Error('Choose a load multiplier of 1 or 5');
const framework =
  process.env.TRADEJS_FRAMEWORK_REPOSITORY_ROOT ??
  resolve(import.meta.dirname, '../../investing');
const host = createRequire(join(framework, 'package.json'));
const { stageProviderFiles, providerFiles } = host(
  '@tradejs/infra/dataProviders',
);
const maxBytes = 256 * 1024 * 1024;
const root = await mkdtemp(join(tmpdir(), 'tradejs-tardis-bench-'));
const signal = new AbortController().signal;
const parts = new Map();
function* data(book) {
  let text =
    'exchange,symbol,timestamp,local_timestamp,' +
    (book ? 'is_snapshot' : 'id') +
    ',side,price,amount\n';
  if (book)
    text +=
      'bybit,ETHUSDT,' +
      t0 +
      ',' +
      t0 +
      ',true,bid,99,5\nbybit,ETHUSDT,' +
      t0 +
      ',' +
      t0 +
      ',true,ask,100,2\n';
  const count = (book ? 864000 : 86400) * multiple;
  for (let i = 0; i < count; i++) {
    const us = t0 + 1 + Math.floor((i * 86400000000) / count);
    const payload = book ? 'false,ask,' + (100 + (i % 50)) : i + ',buy,100';
    text +=
      'bybit,ETHUSDT,' +
      (us - 100) +
      ',' +
      us +
      ',' +
      payload +
      ',' +
      (1 + (i % 121)) +
      '\n';
    if (text.length >= 65536) {
      yield Buffer.from(text);
      text = '';
    }
  }
  if (text) yield Buffer.from(text);
}
try {
  const started = performance.now();
  let rawBytes = 0,
    objectBytes = 0,
    rows = 0;
  for (const ds of dataProviderEntries[0].datasets) {
    const stage = await stageProviderFiles(
      root,
      snapshot.scope,
      maxBytes,
      signal,
    );
    try {
      const io = {
        archive: stage.archive,
        read: () =>
          Readable.from(data(ds.id === 'tardis.bookL2')).pipe(
            createGzip({ level: 1 }),
          ),
      };
      const q = {
        params: { ...params, maxBytes },
        subjects: [symbol],
        from: day,
        to: day + 86400000,
        maxRequests: 2,
        signal,
        cursor: null,
      };
      const [page] = await Array.fromAsync(ds.collect(q, io));
      const part = ds.project({
        subject: symbol,
        rows: page.rows.map((r) => ({ ...r, revision: 1 })),
      });
      objectBytes += await stage.commit();
      rawBytes += part[0].rawBytes;
      rows += part[0].rows;
      parts.set(ds.id, part);
    } finally {
      await stage.cleanup();
    }
  }
  const importMs = performance.now() - started;
  const archive = {
    snapshot,
    ...providerFiles(root, snapshot.scope),
    partitions: async (id) => parts.get(id),
  };
  const spec = {
    snapshot,
    symbol,
    orders: [{ ...order, signalUs: t0 + 82000000000, networkDelayUs: 50000 }],
  };
  const times = [];
  let result;
  for (let i = 0; i < 5; i++) {
    const start = performance.now();
    result = await replayExecution(archive, spec);
    times.push(performance.now() - start);
  }
  assert.equal(result.orders[0].status, 'filled');
  const start = performance.now();
  const reference = await replayExecution(archive, {
    ...spec,
    sequential: true,
  });
  const sequentialMs = performance.now() - start;
  assert.deepEqual(result.orders, reference.orders);
  console.log(
    JSON.stringify({
      multiple,
      rows,
      rawBytes,
      objectBytes,
      importMs,
      medianReplayMs: times.sort((a, b) => a - b)[2],
      sequentialMs,
      peakRssKiB: process.resourceUsage().maxRSS,
      node: process.version,
    }),
  );
} finally {
  await rm(root, { recursive: true, force: true });
}
