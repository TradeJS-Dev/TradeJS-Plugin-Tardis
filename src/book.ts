import type { Change, Checkpoint } from './protocol';

class Side {
  readonly levels: Map<number, number>;
  private best: number | undefined;
  constructor(
    private readonly direction: 1 | -1,
    entries?: [number, number][],
  ) {
    this.levels = new Map(entries);
  }
  clear() {
    this.levels.clear();
    this.best = undefined;
  }
  update(price: number, amount: number) {
    if (amount === 0) {
      this.levels.delete(price);
      if (price === this.best) this.best = undefined;
    } else {
      this.levels.set(price, amount);
      if (this.best !== undefined && (price - this.best) * this.direction > 0)
        this.best = price;
    }
  }
  top() {
    if (this.best === undefined) {
      for (const price of this.levels.keys())
        if (this.best === undefined || (price - this.best) * this.direction > 0)
          this.best = price;
    }
    return this.best;
  }
}

export class Book {
  private readonly bids: Side;
  private readonly asks: Side;
  state: Checkpoint['state'];
  lastUs: number | null;
  constructor(seed?: Checkpoint) {
    this.state = seed?.state ?? 'empty';
    this.lastUs = seed?.lastUs ?? null;
    this.bids = new Side(1, seed?.levels.bids);
    this.asks = new Side(-1, seed?.levels.asks);
  }
  checkpoint(): Checkpoint {
    return {
      state: this.state,
      lastUs: this.lastUs,
      levels: { bids: [...this.bids.levels], asks: [...this.asks.levels] },
    };
  }
  invalidate() {
    this.state = 'invalid';
    this.bids.clear();
    this.asks.clear();
  }
  /** One local timestamp is atomic. Never validate the spread mid-message. */
  apply(rows: Change[]): string | null {
    let snapshot = false,
      seenSnapshot = false;
    for (const row of rows) {
      if (row.kind !== 'bookL2') throw Error('Unexpected trade in L2 stream');
      this.lastUs = row.localUs;
      if (row.snapshot && !snapshot) {
        this.bids.clear();
        this.asks.clear();
        this.state = 'valid';
        seenSnapshot = true;
      }
      snapshot = row.snapshot;
      if (this.state !== 'valid') continue;
      const side = row.side === 'bid' ? this.bids : this.asks;
      side.update(row.price, row.amount);
      if (side.levels.size > 20000) throw Error('Unexpected order book depth');
    }
    if (this.state !== 'valid') return null;
    const bid = this.bids.top(),
      ask = this.asks.top();
    if (seenSnapshot && (bid === undefined || ask === undefined)) {
      this.invalidate();
      return 'incomplete-snapshot';
    }
    if (bid !== undefined && ask !== undefined && bid >= ask) {
      this.invalidate();
      return 'crossed-book';
    }
    return null;
  }
  levels(side: 'buy' | 'sell') {
    if (this.state !== 'valid') return [];
    return [...(side === 'buy' ? this.asks : this.bids).levels].sort(
      ([a], [b]) => (side === 'buy' ? a - b : b - a),
    );
  }
}
