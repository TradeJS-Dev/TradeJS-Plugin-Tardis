import { collect, project, resources } from './collect';
import { dayMs, parseParams } from './plan';
import { replayExecution } from './replay';
import type { IO, Request, Stream } from './protocol';
export { planCollection, type Selection } from './plan';
export { readExecutionRows } from './archive';
export {
  replayExecution,
  type ReplaySpec,
  type DiagnosticOrder,
} from './replay';
export type { Archive, Contract, Stream } from './protocol';

function dataset(stream: Stream) {
  return {
    id: 'tardis.' + stream,
    kind: 'execution' as const,
    schemaVersion: 1,
    projectionVersion: 1,
    subject: { kind: 'symbol' as const },
    lookbackMs: dayMs,
    maxAgeMs: dayMs,
    resources: resources(stream),
    parseParams,
    collect: (request: Request, io: IO) => collect(stream, request, io),
    project,
    ...(stream === 'bookL2' ? { replay: replayExecution } : {}),
  };
}
export const dataProviderEntries = [
  {
    id: 'tardis',
    apiVersion: 1 as const,
    datasets: [dataset('bookL2'), dataset('trades')],
  },
];
