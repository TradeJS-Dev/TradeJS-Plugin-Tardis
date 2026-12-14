import type { Contract, Config, Stream } from './protocol';
export const dayMs = 86400000;
export const dayOf = (at: number) => Math.floor(at / dayMs) * dayMs;
export const natural = (n: unknown): n is number =>
  typeof n === 'number' && Number.isSafeInteger(n) && n >= 0;
export const positive = (n: unknown): n is number =>
  typeof n === 'number' && Number.isFinite(n) && n > 0;
export const validSymbol = (s: unknown): s is string =>
  typeof s === 'string' && /^[A-Z0-9]{1,48}USDT$/.test(s);
export const validHash = (s: unknown): s is string =>
  typeof s === 'string' && /^[a-f0-9]{64}$/.test(s);
export function parseParams(value: unknown): Config {
  const c = value as Config;
  if (
    !c ||
    c.storageAllowed !== true ||
    !natural(c.maxBytes) ||
    !c.maxBytes ||
    !validSymbol(c.symbol) ||
    c.market !== 'bybit-linear-perpetual' ||
    c.amountUnit !== 'base' ||
    !positive(c.priceStep) ||
    !positive(c.amountStep) ||
    !natural(c.listedAt) ||
    !natural(c.validFrom) ||
    !natural(c.validTo) ||
    c.validFrom >= c.validTo ||
    typeof c.evidence !== 'string' ||
    !/^[\w.:-]{1,128}$/.test(c.evidence) ||
    (c.expectedSha256 !== undefined && !validHash(c.expectedSha256)) ||
    (c.gapsUs !== undefined &&
      (typeof c.gapsUs !== 'string' || !/^\d+(,\d+)*$/.test(c.gapsUs)))
  )
    throw Error(
      'Expected verified historical Bybit USDT terms, storage permission and byte limit',
    );
  const {
    symbol,
    market,
    amountUnit,
    priceStep,
    amountStep,
    listedAt,
    validFrom,
    validTo,
    evidence,
    maxBytes,
    storageAllowed,
  } = c;
  return {
    symbol,
    market,
    amountUnit,
    priceStep,
    amountStep,
    listedAt,
    validFrom,
    validTo,
    evidence,
    maxBytes,
    storageAllowed,
    ...(c.expectedSha256 ? { expectedSha256: c.expectedSha256 } : {}),
    ...(c.gapsUs ? { gapsUs: c.gapsUs } : {}),
  };
}

export function preflight(params: Config, day: number, symbol: string) {
  const { maxBytes, expectedSha256, storageAllowed, gapsUs, ...contract } =
    params;
  if (
    !natural(day) ||
    day % dayMs ||
    !natural((day + dayMs) * 1000) ||
    symbol !== contract.symbol ||
    contract.listedAt > day ||
    contract.validFrom > day ||
    contract.validTo < day + dayMs
  )
    throw Error('Unverified instrument terms for this UTC day');
  const breaks = gapsUs?.split(',').map(Number) ?? [];
  if (
    breaks.length > 10000 ||
    breaks.some(
      (n, i) =>
        !natural(n) ||
        n < day * 1000 ||
        n >= (day + dayMs) * 1000 ||
        (i > 0 && n <= breaks[i - 1]!),
    )
  )
    throw Error('Invalid capture gaps');
  return { contract, breaks, sample: new Date(day).getUTCDate() === 1 };
}

export type Selection = {
  contract: Contract;
  day: number;
  stream: Stream;
  maxBytes: number;
  expectedSha256?: string;
  gapsUs?: string;
};
export function planCollection(spec: {
  files: readonly Selection[];
  storageAllowed: boolean;
  maxRequests: number;
  maxBytes: number;
  availableBytes: number;
  previousBook?: Selection;
}) {
  if (
    !Array.isArray(spec.files) ||
    !spec.files.length ||
    !natural(spec.maxBytes) ||
    !natural(spec.availableBytes) ||
    !natural(spec.maxRequests)
  )
    throw Error('Explicit files and budgets required');
  const files = [...spec.files];
  const prior = spec.previousBook;
  if (prior) {
    if (
      prior.stream !== 'bookL2' ||
      !files.some(
        (f) =>
          f.stream === 'bookL2' &&
          f.contract.symbol === prior.contract.symbol &&
          f.day === prior.day + dayMs,
      )
    )
      throw Error('Expected the previous UTC book partition');
    files.unshift(prior);
  }
  let bytes = 0;
  const seen = new Set<string>();
  const jobs = files.map(
    ({
      day,
      stream,
      contract,
      maxBytes,
      expectedSha256,
      gapsUs,
    }: Selection) => {
      const params = parseParams({
        ...contract,
        maxBytes,
        expectedSha256,
        gapsUs,
        storageAllowed: spec.storageAllowed,
      });
      const { symbol } = params;
      preflight(params, day, symbol);
      const key = [stream, symbol, day].join('/');
      if (!['bookL2', 'trades'].includes(stream) || seen.has(key))
        throw Error('Invalid or duplicate partition');
      seen.add(key);
      bytes += maxBytes;
      return {
        dataset: 'tardis.' + stream,
        subjects: [symbol],
        operation: 'backfill' as const,
        from: day,
        to: day + dayMs,
        params,
        maxRequests: 2,
      };
    },
  );
  const requests = jobs.length * 2;
  if (
    bytes > spec.maxBytes ||
    bytes > spec.availableBytes ||
    requests > spec.maxRequests
  )
    throw Error('Insufficient download or storage budget');
  return { jobs, bytes, requests };
}
