import { gzipSync } from 'node:zlib';
import { Book } from './book';
import { decode } from './csv';
import { dayMs, natural, parseParams, preflight, validHash } from './plan';
import type {
  Change,
  Gap,
  IO,
  Index,
  Reader,
  Request,
  Storage,
  Stream,
} from './protocol';

const minute = 60000000;
async function* bytes(data: Uint8Array) {
  yield data;
}
export function resources(stream: Stream) {
  const type = stream === 'bookL2' ? 'incremental_book_L2' : 'trades';
  const base = {
    url: 'https://datasets.tardis.dev/v1/bybit/' + type,
    dailyFile: true as const,
    storageHosts: [
      's3.us-east-1.wasabisys.com',
      's3.eu-central-1.wasabisys.com',
      'datasets.tardis.dev',
    ],
  };
  return {
    sample: base,
    licensed: {
      ...base,
      auth: {
        header: 'Authorization',
        prefix: 'Bearer ',
        env: 'TRADEJS_DATA_TARDIS_API_KEY',
      },
    },
  };
}

async function buildIndex(index: Index, storage: Storage, signal: AbortSignal) {
  const { stream, day, contract, breaks } = index;
  const book = new Book();
  let seed = book.checkpoint(),
    grouped: Change[][] = [],
    count = 0,
    stored = 0;
  let gap: Omit<Gap, 'toUs'> | undefined =
    stream === 'bookL2'
      ? { fromUs: day * 1000, reason: 'missing-snapshot' }
      : undefined;
  let nextBreak = 0;
  function changeGap(time: number, reason?: string) {
    if (gap && gap.fromUs < time) index.gaps.push({ ...gap, toUs: time });
    if (index.gaps.length > 10000) throw Error('Excessive capture gaps');
    gap = reason ? { fromUs: time, reason } : undefined;
  }
  function advance(time: number) {
    while (nextBreak < breaks.length && breaks[nextBreak]! <= time) {
      const at = breaks[nextBreak++]!;
      book.invalidate();
      changeGap(at, 'confirmed-gap');
    }
  }
  function apply(rows: Change[]) {
    const time = rows[0]!.localUs;
    advance(time);
    if (stream === 'bookL2') {
      const issue = book.apply(rows);
      if (issue) changeGap(time, issue);
      else if (book.state === 'valid' && gap) changeGap(time);
    }
    for (const row of rows) {
      index.minExchangeUs = Math.min(row.exchangeUs, index.minExchangeUs);
      index.maxExchangeUs = Math.max(row.exchangeUs, index.maxExchangeUs);
    }
    grouped.push(rows);
    count += rows.length;
    index.rows += rows.length;
  }
  async function flush() {
    if (!count) return;
    const first = grouped[0]![0]!;
    if (index.blocks.length >= 16384) throw Error('Too many index blocks');
    const data = Buffer.from(JSON.stringify({ seed, grouped }));
    if (data.length > 32 * 1024 * 1024) throw Error('Oversized checkpoint');
    const object = await storage.put(bytes(gzipSync(data, { level: 1 })));
    stored += object.bytes;
    index.blocks.push({
      sha256: object.sha256,
      fromUs: first.localUs,
      toUs: grouped.at(-1)![0]!.localUs + 1,
      row: first.line,
      rows: count,
      seed: seed.state,
    });
    seed = book.checkpoint();
    grouped = [];
    count = 0;
  }
  await decode(
    storage.open(index.sha256),
    stream,
    contract,
    day,
    signal,
    (rows) => {
      if (
        count &&
        (count >= 16000 ||
          Math.floor(grouped[0]![0]!.localUs / (15 * minute)) !==
            Math.floor(rows[0]!.localUs / (15 * minute)))
      )
        return flush().then(() => apply(rows));
      apply(rows);
    },
  );
  if (!index.rows) throw Error('Empty partition');
  await flush();
  const end = (day + dayMs) * 1000;
  advance(end);
  changeGap(end);
  return stored;
}

export async function* collect(stream: Stream, q: Request, io: IO) {
  const p = parseParams(q.params);
  const day = q.from,
    storage = io.archive;
  if (
    !storage ||
    storage.freeBytes < p.maxBytes ||
    !natural(q.maxRequests) ||
    q.maxRequests < 2 ||
    q.cursor !== null ||
    q.subjects.length !== 1 ||
    q.to !== day + dayMs ||
    q.to > Date.now()
  )
    throw Error('Expected one completed day, storage and request budgets');
  const { contract, breaks, sample } = preflight(p, day, q.subjects[0]!);
  const symbol = contract.symbol;
  q.signal.throwIfAborted();
  const raw = await storage.put(
    io.read({
      resource: sample ? 'sample' : 'licensed',
      query: {},
      file: { day, symbol },
    }),
  );
  if (
    raw.bytes > p.maxBytes ||
    (p.expectedSha256 && raw.sha256 !== p.expectedSha256)
  )
    throw Error('Invalid source size or checksum');
  const index: Index = {
    version: 1,
    stream,
    day,
    contract,
    breaks,
    blocks: [],
    gaps: [],
    rows: 0,
    sha256: raw.sha256,
    minExchangeUs: Number.MAX_SAFE_INTEGER,
    maxExchangeUs: 0,
  };
  const blockBytes = await buildIndex(index, storage, q.signal);
  const manifest = await storage.put(bytes(Buffer.from(JSON.stringify(index))));
  const objectBytes = raw.bytes + blockBytes + manifest.bytes;
  if (objectBytes > p.maxBytes) throw Error('Storage limit exceeded');
  const minLocalUs = index.blocks[0]!.fromUs,
    maxLocalUs = index.blocks.at(-1)!.toUs - 1;
  const value = {
    sha256: raw.sha256,
    indexSha256: manifest.sha256,
    rows: index.rows,
    rawBytes: raw.bytes,
    objectBytes,
    minLocalUs,
    maxLocalUs,
    minExchangeUs: index.minExchangeUs,
    maxExchangeUs: index.maxExchangeUs,
    blocks: index.blocks.length,
    parserVersion: index.version,
  };
  const row = {
    subject: symbol,
    kind: 'period' as const,
    start: day,
    end: q.to,
    key: String(day),
    value,
    provenance: 'observed' as const,
    publishedAt: null,
    children: index.gaps,
  };
  yield {
    rows: [row],
    coverage: [
      { subject: symbol, from: day, to: q.to, provenance: 'observed' as const },
    ],
    complete: true,
    cursor: null,
  };
}

export function project({ subject, rows }: Reader) {
  const latest = new Map<string, Reader['rows'][number]>();
  for (const row of rows) {
    if (
      row.subject === subject &&
      row.revision > (latest.get(row.key)?.revision ?? 0)
    )
      latest.set(row.key, row);
  }
  return [...latest.values()]
    .map((row) => {
      const v = row.value;
      if (
        row.kind !== 'period' ||
        row.start % dayMs ||
        row.end !== row.start + dayMs ||
        v.parserVersion !== 1 ||
        !natural(v.rows) ||
        !validHash(v.sha256) ||
        !validHash(v.indexSha256)
      )
        throw Error('Invalid execution partition');
      return {
        ...v,
        from: row.start,
        to: row.end,
        rows: v.rows,
        revision: row.revision,
        sha256: v.sha256,
        indexSha256: v.indexSha256,
        gaps: row.children ?? [],
      };
    })
    .sort((a, b) => a.from - b.from);
}
