import { execFileSync } from 'node:child_process';
import assert from 'node:assert/strict';
import {
  copyFileSync,
  mkdtempSync,
  mkdirSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import test from 'node:test';
import { file, t0, quote, order, day, terms, symbol } from './fixtures.mjs';

test('publishes verified daily partitions and reproduces frozen executions offline', async (t) => {
  // The host and plugin use only public package entry points. Run as a separate process.
  const plugin = resolve(import.meta.dirname, '..');
  const framework =
    process.env.TRADEJS_FRAMEWORK_REPOSITORY_ROOT ||
    resolve(plugin, '../investing');
  const host = createRequire(join(framework, 'package.json'));
  const root = mkdtempSync(join(tmpdir(), 'tradejs-tardis-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  process.env.PROJECT_CWD = root;
  process.env.PG_POOL_MAX = '1';
  process.env.PGOPTIONS = '-c search_path=pg_temp';
  const { closeTimescalePool } = host('@tradejs/infra/timescale/client');
  t.after(() => closeTimescalePool());
  const {
    collectProvider,
    prepareDataSnapshot,
    createDataPlan,
    replayProviderExecution,
    providerCoverage,
  } = host('@tradejs/node/dataProviders');
  const scope = join(root, 'node_modules', '@tradejs');
  mkdirSync(scope, { recursive: true });
  symlinkSync(plugin, join(scope, 'plugin-tardis'), 'dir');
  symlinkSync(
    join(framework, 'node_modules', '@tradejs', 'types'),
    join(scope, 'types'),
    'dir',
  );
  const contract = join(root, 'host-contract.mts');
  copyFileSync(join(import.meta.dirname, 'host-contract.mts'), contract);
  execFileSync(
    process.execPath,
    [
      createRequire(import.meta.url).resolve('typescript/bin/tsc'),
      '--strict',
      '--target',
      'ES2022',
      '--module',
      'NodeNext',
      '--noEmit',
      contract,
    ],
    { cwd: root, stdio: 'inherit' },
  );
  writeFileSync(
    join(root, 'tradejs.config.cjs'),
    "module.exports={dataProviders:['@tradejs/plugin-tardis']}",
  );

  const { planCollection } = createRequire(join(root, 'package.json'))(
    '@tradejs/plugin-tardis',
  );
  const dataset = 'tardis.bookL2';
  const plan = planCollection({
    files: ['bookL2', 'trades'].map((stream) => ({
      day,
      contract: terms,
      maxBytes: 500000,
      stream,
    })),
    storageAllowed: true,
    maxBytes: 1000000,
    maxRequests: 4,
    availableBytes: 10000000,
  });
  const [job, trades] = plan.jobs.map((item) => ({
    ...item,
    projectRoot: root,
  }));
  const input = { dataset, schemaVersion: 1, projectionVersion: 1, params: {} };
  for (const mode of ['observe', 'optional', 'required']) {
    await assert.rejects(
      createDataPlan(root, symbol, undefined, { inputs: [{ ...input, mode }] }),
      /Incompatible/,
    );
  }
  let book = file(quote()),
    tape = file([[t0 + 110, 'trade-1', 'buy', 100, 1]], 'trades');
  const http = t.mock.method(globalThis, 'fetch', async (url, { headers }) => {
    assert.equal(url.host, 'datasets.tardis.dev');
    assert.equal(headers.has('Authorization'), false);
    assert.match(
      url.pathname,
      /^\/v1\/bybit\/(incremental_book_L2|trades)\/2024\/01\/01\/ETHUSDT\.csv\.gz$/,
    );
    const type = url.pathname.split('/')[3];
    return new Response(type === 'trades' ? tape : book);
  });
  const first = await collectProvider(job);
  assert.equal(first.updates, 1);
  const repeat = await collectProvider(job);
  assert.equal(repeat.updates, 0);
  assert.equal(repeat.repeats, 1);
  const original = await collectProvider(trades);
  const replay = async (snapshot) =>
    replayProviderExecution(root, dataset, {
      snapshot,
      symbol,
      orders: [order],
    });
  const result = await replay(original.snapshot);
  assert.equal(result.orders[0].averagePrice, 101);
  assert.equal(result.orders[0].activity.tradeCount, 1);
  assert.equal((await providerCoverage(job)).subjects[0].partitions[0].rows, 3);
  book = book.subarray(0, book.length - 5);
  await assert.rejects(collectProvider(job));
  assert.deepEqual(await prepareDataSnapshot(root), original.snapshot);
  book = file(quote(t0 + 100, 101));
  const next = await collectProvider(job);
  assert.equal(next.updates, 1);
  const coverage = await providerCoverage(job);
  assert.equal(coverage.subjects[0].versions, 2);
  assert.equal(coverage.subjects[0].partitions[0].revision, 2);
  const calls = http.mock.callCount();
  assert.deepEqual(await replay(original.snapshot), result);
  assert.equal((await replay(next.snapshot)).orders[0].averagePrice, 305 / 3);
  await assert.rejects(replay({ ...next.snapshot, scope: 'wrong' }), /scope/);
  await assert.rejects(
    replay({ ...next.snapshot, hash: 'f'.repeat(64) }),
    /snapshot/,
  );
  // Exercise the packaged CLI router with the same temporary PostgreSQL
  // session. The router cleans up the connection when the command ends.
  const cliPath = join(framework, 'packages/cli/dist/cli.js');
  const specPath = join(root, 'execution.json');
  writeFileSync(
    specPath,
    JSON.stringify({ snapshot: original.snapshot, symbol, orders: [order] }),
  );
  const cli = host(cliPath);
  const stdout = t.mock.method(console, 'log', () => {});
  process.argv = [
    process.execPath,
    cliPath,
    'data:replay',
    '--dataset',
    dataset,
    '--spec',
    specPath,
  ];
  await cli.main();
  const report = JSON.parse(stdout.mock.calls.at(-1).arguments[0]);
  stdout.mock.restore();
  assert.deepEqual(report, result);
  assert.equal(http.mock.callCount(), calls);
});
