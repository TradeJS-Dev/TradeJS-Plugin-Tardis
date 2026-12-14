import { createHash } from 'node:crypto';
import { gunzipSync } from 'node:zlib';
import { Book } from './book';
import { dayMs, dayOf, natural, validHash, validSymbol } from './plan';
import type { Archive, Change, Checkpoint, Index, Stream } from './protocol';

const dayUs = dayMs * 1000;
const utcDay = (timeUs: number) => dayOf(Math.floor(timeUs / 1000));
async function verified(archive: Archive, hash: string) {
  const checksum = createHash('sha256');
  const chunks: Uint8Array[] = [];
  let size = 0;
  for await (const part of archive.open(hash)) {
    size += part.byteLength;
    if (size > 32 * 1024 * 1024) throw Error('Oversized replay block');
    checksum.update(part);
    chunks.push(part);
  }
  if (checksum.digest('hex') !== hash) throw Error('Replay checksum mismatch');
  return Buffer.concat(chunks);
}

export class Timeline {
  private readonly catalog = new Map<string, Index & { indexSha256: string }>();
  constructor(
    private readonly archive: Archive,
    readonly symbol: string,
    private readonly sequential: boolean,
    private readonly previous: boolean,
  ) {
    if (!validSymbol(symbol)) throw Error('Expected a USDT perpetual');
  }
  sources() {
    return [...this.catalog.values()].map(
      ({ day, stream, sha256, rows, version, indexSha256, contract }) => ({
        indexSha256,
        contract,
        day,
        stream,
        sha256,
        rows,
        parserVersion: version,
      }),
    );
  }
  async index(stream: Stream, day: number) {
    const key = stream + '/' + day;
    const cached = this.catalog.get(key);
    if (cached) return cached;
    const partitions = await this.archive.partitions(
      'tardis.' + stream,
      this.symbol,
      day,
      day + dayMs,
    );
    if (!partitions.length) return null;
    const p = partitions[0]!;
    if (
      partitions.length !== 1 ||
      p.from !== day ||
      p.to !== day + dayMs ||
      !validHash(p.indexSha256)
    )
      throw Error('Ambiguous partition');
    const index: Index = JSON.parse(
      (await verified(this.archive, p.indexSha256)).toString(),
    );
    if (
      index.version !== 1 ||
      index.day !== day ||
      index.stream !== stream ||
      index.contract.symbol !== this.symbol ||
      index.sha256 !== p.sha256 ||
      index.rows !== p.rows ||
      !index.blocks.length
    )
      throw Error('Partition index mismatch');
    const source = { ...index, indexSha256: p.indexSha256 };
    this.catalog.set(key, source);
    return source;
  }
  private async block(index: Index, i: number) {
    const ref = index.blocks[i]!;
    const bytes = await verified(this.archive, ref.sha256);
    const data: { seed: Checkpoint; grouped: Change[][] } = JSON.parse(
      gunzipSync(bytes, { maxOutputLength: 32 * 1024 * 1024 }).toString(),
    );
    if (
      data.seed.state !== ref.seed ||
      data.grouped[0]?.[0]?.line !== ref.row ||
      data.grouped.at(-1)?.at(-1)?.line !== ref.row + ref.rows - 1
    )
      throw Error('Invalid execution checkpoint');
    return data;
  }
  async bookAt(atUs: number, previous = this.previous): Promise<Book> {
    const day = utcDay(atUs);
    const index = await this.index('bookL2', day);
    if (!index) return new Book();
    let start = this.sequential
      ? 0
      : Math.max(
          0,
          index.blocks.findLastIndex((b) => b.fromUs <= atUs),
        );
    const needSeed = index.blocks[start]!.seed === 'empty';
    if (needSeed && previous) start = 0;
    let book = new Book();
    if (needSeed && previous && day >= dayMs) {
      const prior = await this.index('bookL2', day - dayMs);
      if (
        prior &&
        prior.contract.priceStep === index.contract.priceStep &&
        prior.contract.amountStep === index.contract.amountStep
      )
        book = await this.bookAt(day * 1000 - 1, false);
    }
    let gap = 0;
    if (start > 0) {
      const before = index.blocks[start - 1]!.toUs;
      while (index.breaks[gap] !== undefined && index.breaks[gap]! < before)
        gap++;
    }
    const invalidate = (until: number) => {
      while (index.breaks[gap] !== undefined && index.breaks[gap]! <= until) {
        book.invalidate();
        gap++;
      }
    };
    for (
      let i = start;
      i < index.blocks.length && index.blocks[i]!.fromUs <= atUs;
      i++
    ) {
      const { seed, grouped } = await this.block(index, i);
      if (i === start && start > 0) book = new Book(seed);
      for (const rows of grouped) {
        const time = rows[0]!.localUs;
        if (time > atUs) break;
        invalidate(time);
        book.apply(rows);
      }
    }
    invalidate(atUs);
    return book;
  }
  async *events(stream: Stream, fromUs: number, toUs: number) {
    for (let day = utcDay(fromUs); day * 1000 < toUs; day += dayMs) {
      const index = await this.index(stream, day);
      if (!index) continue;
      for (const [i, ref] of index.blocks.entries()) {
        if (ref.toUs <= fromUs || ref.fromUs >= toUs) continue;
        const { grouped } = await this.block(index, i);
        for (const rows of grouped) {
          if (rows[0]!.localUs < fromUs || rows[0]!.localUs >= toUs) continue;
          for (const row of rows)
            yield { ...row, availableAt: Math.ceil(row.localUs / 1000) };
        }
      }
    }
  }
  async activity(fromUs: number, toUs: number) {
    let tradesCovered = true,
      bookCovered = true;
    for (let day = utcDay(fromUs); day * 1000 <= toUs; day += dayMs) {
      const trades = await this.index('trades', day);
      const book = await this.index('bookL2', day);
      if (
        !trades ||
        trades.gaps.some((g) => g.fromUs <= toUs && g.toUs > fromUs)
      )
        tradesCovered = false;
      if (!book) bookCovered = false;
      for (const gap of book?.gaps ?? []) {
        if (gap.fromUs > toUs || gap.toUs <= fromUs) continue;
        if (
          gap.reason === 'missing-snapshot' &&
          this.previous &&
          (await this.bookAt(Math.max(fromUs, day * 1000))).state === 'valid'
        )
          continue;
        bookCovered = false;
      }
      if (
        book &&
        trades &&
        (book.contract.amountStep !== trades.contract.amountStep ||
          book.contract.priceStep !== trades.contract.priceStep)
      )
        throw Error('Incompatible historical instrument terms');
    }
    // Merge the two observation clocks without treating trades as book deltas.
    const book = this.events('bookL2', fromUs, toUs + 1),
      trades = this.events('trades', fromUs, toUs + 1);
    let b = await book.next(),
      t = await trades.next();
    let count = 0,
      amount = 0,
      uncertain = false;
    let lastBook: Change | undefined, lastTrade: Change | undefined;
    while (!b.done || !t.done) {
      const nextBook =
        !b.done && (t.done || b.value.localUs <= t.value.localUs);
      const row = nextBook ? b.value : t.value;
      if (!row) break;
      const other = nextBook ? lastTrade : lastBook;
      if (
        other &&
        (row.localUs === other.localUs || row.exchangeUs <= other.exchangeUs)
      )
        uncertain = true;
      if (nextBook) {
        lastBook = row;
        b = await book.next();
      } else {
        lastTrade = row;
        count++;
        amount += row.amount;
        t = await trades.next();
      }
    }
    return {
      bookCovered,
      tradesCovered,
      tradeCount: tradesCovered ? count : null,
      tradeAmount: tradesCovered ? amount : null,
      orderUncertain: !tradesCovered || !bookCovered || uncertain,
    };
  }
}

/** Half-open local receive time interval. No database or HTTP access outside the supplied archive. */
export async function* readExecutionRows(
  archive: Archive,
  stream: Stream,
  symbol: string,
  fromUs: number,
  toUs: number,
) {
  if (
    !['bookL2', 'trades'].includes(stream) ||
    !natural(fromUs) ||
    !natural(toUs) ||
    toUs <= fromUs ||
    toUs - fromUs > dayUs
  )
    throw Error('Invalid execution interval');
  yield* new Timeline(archive, symbol, false, false).events(
    stream,
    fromUs,
    toUs,
  );
}
