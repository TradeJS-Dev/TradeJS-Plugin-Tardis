import { createHash } from 'node:crypto';
import { Timeline } from './archive';
import { units } from './csv';
import { dayMs, dayOf, natural, positive, validSymbol } from './plan';
import type { Archive, Snapshot } from './protocol';

export interface DiagnosticOrder {
  id: string;
  signalUs: number;
  sendDelayUs: number;
  networkDelayUs: number;
  feedDelayUs: number;
  side: 'buy' | 'sell';
  quantity: number;
  feeBps: number;
  signalPrice: number;
  baselinePrice: number;
}
export interface ReplaySpec {
  snapshot: Snapshot;
  symbol: string;
  orders: DiagnosticOrder[];
  previousDay?: boolean;
  sequential?: boolean;
}

function check(spec: ReplaySpec, archive: Archive) {
  const snap = spec?.snapshot;
  if (
    !snap ||
    snap.hash !== archive.snapshot.hash ||
    snap.scope !== archive.snapshot.scope ||
    snap.sequence !== archive.snapshot.sequence ||
    !validSymbol(spec.symbol) ||
    !Array.isArray(spec.orders) ||
    !spec.orders.length ||
    spec.orders.length > 1000 ||
    (spec.previousDay !== undefined && typeof spec.previousDay !== 'boolean') ||
    (spec.sequential !== undefined && typeof spec.sequential !== 'boolean')
  )
    throw Error('Expected pinned execution specification');
  const ids = new Set<string>();
  for (const order of spec.orders) {
    if (
      !order ||
      typeof order.id !== 'string' ||
      !order.id.trim() ||
      ids.has(order.id) ||
      !natural(order.signalUs) ||
      !natural(order.sendDelayUs) ||
      !natural(order.networkDelayUs) ||
      !natural(order.feedDelayUs) ||
      order.signalUs <= order.feedDelayUs ||
      !natural(order.signalUs + order.sendDelayUs + order.networkDelayUs + 1) ||
      order.sendDelayUs + order.networkDelayUs > dayMs * 1000 ||
      order.feedDelayUs > dayMs * 1000 ||
      !['buy', 'sell'].includes(order.side) ||
      !positive(order.quantity) ||
      !positive(order.signalPrice) ||
      !positive(order.baselinePrice) ||
      !Number.isFinite(order.feeBps) ||
      order.feeBps < 0 ||
      order.feeBps > 10000
    )
      throw Error('Invalid diagnostic order');
    ids.add(order.id);
  }
}
async function estimate(timeline: Timeline, order: DiagnosticOrder) {
  const {
    side,
    quantity,
    signalUs,
    feedDelayUs,
    sendDelayUs,
    networkDelayUs,
    signalPrice,
    feeBps,
    baselinePrice,
  } = order;
  const sentUs = signalUs + sendDelayUs,
    executionUs = sentUs + networkDelayUs;
  const cutoffUs = executionUs - feedDelayUs;
  const day = dayOf(Math.floor(cutoffUs / 1000));
  const index = await timeline.index('bookL2', day);
  const activity = await timeline.activity(signalUs - feedDelayUs, cutoffUs);
  const book = await timeline.bookAt(cutoffUs);
  if (book.state !== 'valid') {
    activity.bookCovered = false;
    activity.orderUncertain = true;
  }
  const base = {
    order,
    sentUs,
    executionUs,
    cutoffUs,
    bookTimeUs: book.lastUs,
    activity,
  };
  if (!index || book.state !== 'valid')
    return {
      ...base,
      status: 'unavailable' as const,
      reason: !index
        ? 'missing-partition'
        : book.state === 'empty'
          ? 'missing-snapshot'
          : 'book-gap',
      filled: null,
      remainder: quantity,
      averagePrice: null,
      fee: null,
      costs: null,
    };
  const step = index.contract.amountStep;
  const requested = units(quantity, step);
  const levels = book.levels(side);
  const best = levels[0]?.[0] ?? null;
  const atSend =
    sentUs === executionUs ? book : await timeline.bookAt(sentUs - feedDelayUs);
  const sentPrice = atSend.levels(side)[0]?.[0] ?? null;
  let left = requested,
    notional = 0;
  const fills = [];
  for (const [price, amount] of levels) {
    if (!left) break;
    const take = Math.min(left, units(amount, step));
    const size = take * step;
    fills.push({ price, quantity: size });
    notional += size * price;
    left -= take;
  }
  const filled = (requested - left) * step,
    fee = (notional * feeBps) / 10000;
  const sign = side === 'buy' ? 1 : -1;
  const averagePrice = filled ? notional / filled : null;
  const costs =
    best === null
      ? null
      : {
          beforeSend:
            sentPrice === null
              ? null
              : sign * (sentPrice - signalPrice) * filled,
          inTransit:
            sentPrice === null ? null : sign * (best - sentPrice) * filled,
          depth: sign * (notional - best * filled),
          total: sign * (notional - signalPrice * filled) + fee,
          baseline:
            sign * (baselinePrice - signalPrice) * filled +
            (baselinePrice * filled * feeBps) / 10000,
          difference:
            sign * (notional - baselinePrice * filled) +
            fee -
            (baselinePrice * filled * feeBps) / 10000,
        };
  return {
    ...base,
    status: left ? ('partial' as const) : ('filled' as const),
    filled,
    remainder: left * step,
    averagePrice,
    best,
    sentPrice,
    fills,
    fee,
    costs,
  };
}
export async function replayExecution(archive: Archive, input: unknown) {
  const spec = structuredClone(input) as ReplaySpec;
  check(spec, archive);
  const timeline = new Timeline(
    archive,
    spec.symbol,
    !!spec.sequential,
    !!spec.previousDay,
  );
  const orders = [];
  for (const order of spec.orders) orders.push(await estimate(timeline, order));
  return {
    model: 'tardis-visible-l2-v1',
    verification: 'csv-without-exchange-sequence',
    currency: 'USDT',
    snapshot: archive.snapshot,
    symbol: spec.symbol,
    specSha256: createHash('sha256').update(JSON.stringify(spec)).digest('hex'),
    partitions: timeline.sources(),
    orders,
  };
}
