import { createGunzip } from 'node:zlib';
import { pipeline } from 'node:stream/promises';
import { natural } from './plan';
import type { Change, Contract, Stream } from './protocol';

const headers = {
  bookL2:
    'exchange,symbol,timestamp,local_timestamp,is_snapshot,side,price,amount',
  trades: 'exchange,symbol,timestamp,local_timestamp,id,side,price,amount',
};
export function units(value: number, step: number) {
  const n = value / step;
  if (
    !Number.isSafeInteger(Math.round(n)) ||
    Math.abs(n - Math.round(n)) > 1e-7 ||
    (value !== 0 && Math.round(n) === 0)
  )
    throw Error('Off-grid price or quantity');
  return Math.round(n);
}
function decimal(s: string, step: number) {
  if (!/^\d+(?:\.\d+)?$/.test(s)) throw Error('Invalid price or amount');
  const n = Number(s);
  units(n, step);
  return n;
}
function parse(
  line: string,
  stream: Stream,
  contract: Contract,
  position: number,
): Change {
  const columns = line.split(',');
  if (
    columns.length !== 8 ||
    columns[0] !== 'bybit' ||
    columns[1] !== contract.symbol ||
    !/^\d+$/.test(columns[2]!) ||
    !/^\d+$/.test(columns[3]!)
  )
    throw Error('Invalid Bybit row');
  const exchangeUs = Number(columns[2]),
    localUs = Number(columns[3]);
  const price = decimal(columns[6]!, contract.priceStep),
    amount = decimal(columns[7]!, contract.amountStep);
  if (!natural(exchangeUs) || !natural(localUs) || !price)
    throw Error('Invalid timestamp or zero price');
  const row = { line: position, exchangeUs, localUs, price, amount };
  const side = columns[5],
    flag = columns[4]!;
  if (stream === 'bookL2') {
    if (
      (side !== 'bid' && side !== 'ask') ||
      (flag !== 'true' && flag !== 'false')
    )
      throw Error('Invalid book side or snapshot flag');
    return { ...row, kind: stream, side, snapshot: flag === 'true' };
  }
  if ((side !== 'buy' && side !== 'sell' && side !== 'unknown') || !amount)
    throw Error('Invalid trade');
  return { ...row, kind: stream, id: flag, side };
}

export async function decode(
  source: AsyncIterable<Uint8Array>,
  stream: Stream,
  contract: Contract,
  day: number,
  signal: AbortSignal,
  accept: (rows: Change[]) => Promise<void> | void,
) {
  let lineNo = 0,
    last = 0;
  let group: Change[] = [];
  await pipeline(
    source,
    createGunzip(),
    async (input) => {
      const decoder = new TextDecoder('utf-8', { fatal: true });
      let tail = '';
      for await (const part of input) {
        const lines = (tail + decoder.decode(part, { stream: true })).split(
          '\n',
        );
        tail = lines.pop()!;
        if (tail.length > 1024) throw Error('Oversized CSV record');
        for (const raw of lines) {
          const line = raw.endsWith('\r') ? raw.slice(0, -1) : raw;
          if (!lineNo++) {
            if (line !== headers[stream])
              throw Error('Unexpected Tardis CSV schema');
            continue;
          }
          if (!line || line.length > 1024) throw Error('Invalid record size');
          const row = parse(line, stream, contract, lineNo - 1);
          if (
            row.localUs < last ||
            row.localUs < day * 1000 ||
            row.localUs >= (day + 86400000) * 1000
          )
            throw Error('Out of order or wrong UTC partition');
          if (last !== row.localUs && group.length) {
            const wait = accept(group);
            if (wait) await wait;
            group = [];
          }
          group.push(row);
          if (group.length > 40000) throw Error('Oversized message');
          last = row.localUs;
        }
      }
      if (tail + decoder.decode() || !lineNo)
        throw Error('Missing header or incomplete CSV row');
    },
    { signal },
  );
  if (group.length) await accept(group);
}
