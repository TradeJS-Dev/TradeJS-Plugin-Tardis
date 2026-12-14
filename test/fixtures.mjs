import { gzipSync } from 'node:zlib';
import { createHash } from 'node:crypto';
import { buffer } from 'node:stream/consumers';
import { dataProviderEntries, replayExecution } from '@tradejs/plugin-tardis';
export const day = Date.UTC(2024, 0, 1),
  t0 = day * 1000,
  symbol = 'ETHUSDT';
export const terms = {
  market: 'bybit-linear-perpetual',
  symbol,
  amountUnit: 'base',
  listedAt: day - 900000000,
  validFrom: day - 86400000,
  validTo: day + 2 * 86400000,
  priceStep: 0.01,
  amountStep: 0.01,
  evidence: 'synthetic-v1',
};
export const order = {
  id: 'a',
  signalUs: t0 + 105,
  sendDelayUs: 2,
  networkDelayUs: 4,
  feedDelayUs: 1,
  side: 'buy',
  quantity: 3,
  signalPrice: 99,
  baselinePrice: 100,
  feeBps: 10,
};
export const snapshot = {
  scope: 'a'.repeat(64),
  sequence: 1,
  hash: 'b'.repeat(64),
};
export const quote = (us = t0 + 100, ask = 100) => [
  [us, true, 'bid', 99, 5],
  [us, true, 'ask', ask, 2],
  [us, true, 'ask', 103, 1],
];
export function file(rows, stream = 'bookL2', asset = symbol) {
  const header =
    'exchange,symbol,timestamp,local_timestamp,' +
    (stream === 'bookL2' ? 'is_snapshot' : 'id') +
    ',side,price,amount';
  return gzipSync(
    [
      header,
      ...rows.map(([time, flag, side, price, qty, exchange = time - 30]) =>
        ['bybit', asset, exchange, time, flag, side, price, qty].join(','),
      ),
    ].join('\n') + '\n',
  );
}
export const digest = (bytes) =>
  createHash('sha256').update(bytes).digest('hex');
export const params = { ...terms, maxBytes: 5000000, storageAllowed: true };
export function fixture() {
  const objects = new Map(),
    catalog = new Map(),
    requests = [];
  const archive = {
    freeBytes: 10000000,
    snapshot,
    async put(source) {
      const bytes = await buffer(source),
        sha256 = digest(bytes);
      objects.set(sha256, bytes);
      return { bytes: bytes.length, sha256 };
    },
    async *open(hash) {
      if (!objects.has(hash)) throw Error('Missing object');
      yield objects.get(hash);
    },
    async partitions(id, subject, from) {
      return catalog.get(id + '/' + subject + '/' + from) ?? [];
    },
  };
  async function ingest(data, stream = 'bookL2', start = day, options = {}) {
    const ds = dataProviderEntries[0].datasets.find(
      (x) => x.id === 'tardis.' + stream,
    );
    const request = {
      params: { ...params, ...options },
      from: start,
      to: start + 86400000,
      maxRequests: 2,
      subjects: [symbol],
      operation: 'backfill',
      signal: new AbortController().signal,
      cursor: null,
    };
    const io = {
      archive,
      async *read(request) {
        requests.push(request);
        yield data.subarray(0, 8);
        yield data.subarray(8);
      },
    };
    const batches = await Array.fromAsync(ds.collect(request, io));
    const records = batches[0].rows.map((r) => ({ ...r, revision: 1 }));
    const partitions = ds.project({ rows: records, subject: symbol });
    catalog.set(ds.id + '/' + symbol + '/' + start, partitions);
    return partitions[0];
  }
  const run = (overrides = {}, extra = {}) =>
    replayExecution(archive, {
      snapshot,
      symbol,
      orders: [{ ...order, ...overrides }],
      ...extra,
    });
  const fill = async (...args) => (await run(...args)).orders[0];
  return { archive, objects, catalog, requests, ingest, run, fill };
}
