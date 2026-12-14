import type { AiFeaturePrimitive } from '@tradejs/types';

// Minimal structural declarations until the new TradeJS host types ship.
// The integration test compiles these exports against the built host.
export type Values = Readonly<Record<string, AiFeaturePrimitive>>;
export type Range = { from: number; to: number };
export type Snapshot = { scope: string; sequence: number; hash: string };
export type Files = { open(hash: string): AsyncIterable<Uint8Array> };
export type Storage = Files & {
  freeBytes: number;
  put(
    data: AsyncIterable<Uint8Array>,
  ): Promise<{ sha256: string; bytes: number }>;
};
export type IO = {
  archive?: Storage;
  read(q: {
    resource: string;
    query: Readonly<Record<string, string>>;
    file?: { day: number; symbol: string };
  }): AsyncIterable<Uint8Array>;
};
export type Request = Range & {
  params: Values;
  subjects: readonly string[];
  signal: AbortSignal;
  maxRequests: number;
  cursor: string | null;
};
export type Reader = {
  subject: string;
  rows: readonly ({
    subject: string;
    key: string;
    revision: number;
    value: Values;
    children?: readonly Values[];
  } & (
    { kind: 'period'; start: number; end: number } | { kind: 'event' | 'tick' }
  ))[];
};
export type Partition = Range & {
  sha256: string;
  indexSha256?: string;
  rows: number;
};
export type Archive = Files & {
  snapshot: Snapshot;
  partitions(
    id: string,
    symbol: string,
    from: number,
    to: number,
  ): Promise<readonly Partition[]>;
};
export type Stream = 'bookL2' | 'trades';
export type Contract = {
  symbol: string;
  market: 'bybit-linear-perpetual';
  amountUnit: 'base';
  priceStep: number;
  amountStep: number;
  listedAt: number;
  validFrom: number;
  validTo: number;
  evidence: string;
};
export type Config = Contract & {
  storageAllowed: true;
  maxBytes: number;
  expectedSha256?: string;
  gapsUs?: string;
};
export type Change = {
  localUs: number;
  exchangeUs: number;
  line: number;
  price: number;
  amount: number;
} & (
  | { kind: 'bookL2'; side: 'bid' | 'ask'; snapshot: boolean }
  | { kind: 'trades'; side: 'buy' | 'sell' | 'unknown'; id: string }
);
export type Levels = { bids: [number, number][]; asks: [number, number][] };
export type Gap = { fromUs: number; toUs: number; reason: string };
export type Checkpoint = {
  state: 'empty' | 'valid' | 'invalid';
  levels: Levels;
  lastUs: number | null;
};
export type Block = {
  fromUs: number;
  toUs: number;
  sha256: string;
  row: number;
  rows: number;
  seed: Checkpoint['state'];
};
export type Index = {
  version: 1;
  stream: Stream;
  day: number;
  contract: Contract;
  sha256: string;
  blocks: Block[];
  gaps: Gap[];
  rows: number;
  minExchangeUs: number;
  maxExchangeUs: number;
  breaks: number[];
};
