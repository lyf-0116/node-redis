import { ErrorReply } from '../errors';
import type {
  CommandArguments,
  RedisArgument,
  TransformReply,
  TypeMapping
} from '../RESP/types';
import type RedisCommandsQueue from './commands-queue';
import { prefixKeys } from './parser';

/**
 * The definitive outcome of one position in a {@link BatchWriteResult}.
 *
 * - `fulfilled`: a reply (or a transformed reply) was matched to this position.
 * - `server-error`: Redis answered this position with an error reply (for example
 *   `WRONGTYPE`); the command was rejected by the server and did not apply.
 * - `unknown`: no reply could be matched to this position because the connection was
 *   lost (or the command timed out/was aborted) while its reply was in flight. The
 *   command may have reached the server and applied, so this position is retryable
 *   only with an idempotency token.
 */
export type BatchWriteEntryState = 'fulfilled' | 'server-error' | 'unknown';

/**
 * Batch-level adjudication. The three states are mutually exclusive and keep the
 * server-rejected partial-success case apart from a transport interruption:
 *
 * - `fulfilled`: every position received a successful reply.
 * - `partial`: every position was adjudicated from a reply; at least one position
 *   was rejected by the server. The successful positions have applied.
 * - `interrupted`: at least one position has no definitive reply (`unknown`); the
 *   batch is safe to retry only through the idempotent retry path.
 */
export type BatchWriteStatus = 'fulfilled' | 'partial' | 'interrupted';

export interface BatchWriteEntryResult<T = unknown> {
  /** Original zero-based position in the request; never reordered. */
  index: number;
  state: BatchWriteEntryState;
  /** The transformed reply when `state` is `fulfilled`. */
  value?: T;
  /** The settlement error when `state` is `server-error` or `unknown`. */
  error?: Error;
  /** True only for a definitive Redis error reply. */
  serverRejected: boolean;
  /** The stable dedup token used for this position, when idempotency is enabled. */
  idempotencyKey?: string;
}

export interface BatchWriteResult<T = unknown> {
  /** Batch-level adjudication. */
  status: BatchWriteStatus;
  /** Number of positions in the original request. */
  size: number;
  /** One entry per request position, in request order. */
  results: Array<BatchWriteEntryResult<T>>;
  fulfilledCount: number;
  serverErrorCount: number;
  unknownCount: number;
  /** The batch idempotency key, when one was supplied. */
  idempotencyKey?: string;
  /** True when the batch ended on a broken connection mid-reply. */
  interrupted: boolean;
  /** Number of attempts that produced this merged result (1 for the first run). */
  attempts: number;
  /**
   * Re-runs only the positions whose outcome is `unknown`, reusing their original
   * idempotency tokens, and returns a merged positional result. Definitive positions
   * (successful or server-rejected) are never sent again.
   */
  retry: () => Promise<BatchWriteResult<T>>;
}

/**
 * One batch position. A bare array is the raw RESP arguments, e.g.
 * `['INCR', 'stock:1']`. The object form optionally carries a per-position
 * transform and a stable idempotency token.
 */
export type BatchWriteEntryInput =
  | Array<RedisArgument>
  | {
      args: CommandArguments | ReadonlyArray<RedisArgument>;
      transformReply?: TransformReply;
      idempotencyKey?: string;
    };

export type BatchWriteInput = ReadonlyArray<BatchWriteEntryInput>;

export interface BatchWriteOptions {
  /**
   * Stable key for the whole batch. When set (or when an entry carries its own
   * `idempotencyKey`), every position is executed through a server-side dedup
   * envelope so retrying an `unknown` position can never apply the write twice.
   * Reuse the same key for retries of the same logical batch.
   */
  idempotencyKey?: string;
  /** Per-batch send/read timeout (milliseconds), forwarded to the queue. */
  timeout?: number;
  /** Abort signal forwarded to the queue. */
  abortSignal?: AbortSignal;
  /** See `CommandOptions.rejectInFlight` in `commands-queue.ts`. */
  rejectInFlight?: boolean;
}

/**
 * The slice of the client the batch runner needs. The `RedisClient` method supplies
 * its private queue and write scheduling without exposing queue internals publicly.
 */
export interface BatchWriteHost {
  queue: Pick<RedisCommandsQueue, 'addBatch'>;
  scheduleWrite: () => void;
  typeMapping?: TypeMapping;
  keyPrefix?: RedisArgument;
  commandTimeout?: number;
  commandAbortSignal?: AbortSignal;
  commandRejectInFlight?: boolean;
}

interface NormalizedEntry {
  index: number;
  /** Arguments actually written to the wire (the dedup envelope when enabled). */
  args: ReadonlyArray<RedisArgument>;
  transformReply?: TransformReply;
  preserve?: unknown;
  idempotencyKey?: string;
}

const DEDUP_MARKER_PREFIX = '__node_redis_batch_idem__:';

/**
 * Idempotent write envelope. KEYS[1] is the per-position dedup marker. The original
 * command is passed as ARGV[1..] (`ARGV[1]` is the command name). On the first
 * execution the command runs and its scalar reply is recorded in the marker together
 * with the marker; a replay with an existing marker returns the recorded reply without
 * executing the command again. A server error from the inner command is propagated as a
 * Redis error reply and the marker is not written, so a rejected position stays
 * definitively rejected.
 */
const IDEMPOTENT_BATCH_SCRIPT = `
local marker = KEYS[1]
if redis.call('EXISTS', marker) == 1 then
  local stored = redis.call('GET', marker)
  if type(stored) == 'string' then
    if string.sub(stored, 1, 2) == 'i:' then
      return tonumber(string.sub(stored, 3))
    end
    return string.sub(stored, 3)
  end
  return stored
end
local command = ARGV[1]
local ok, reply = pcall(function()
  return redis.call(command, unpack(ARGV, 2, #ARGV))
end)
if not ok then
  return redis.error_reply(tostring(reply))
end
if type(reply) == 'number' then
  redis.call('SET', marker, 'i:' .. tostring(reply))
else
  redis.call('SET', marker, 's:' .. tostring(reply))
end
return reply
`;

function normalizeEntry(
  item: BatchWriteEntryInput,
  index: number,
  options: BatchWriteOptions,
  keyPrefix?: RedisArgument
): NormalizedEntry {
  let args: ReadonlyArray<RedisArgument>;
  let transformReply: TransformReply | undefined;
  let entryKey: string | undefined;
  let preserve: unknown;

  if (Array.isArray(item)) {
    args = item;
  } else {
    args = item.args;
    transformReply = item.transformReply;
    entryKey = item.idempotencyKey;
    preserve = (item.args as CommandArguments).preserve;
  }

  const idempotencyKey = entryKey ?? (options.idempotencyKey === undefined
    ? undefined
    : `${options.idempotencyKey}#${index}`);

  if (idempotencyKey === undefined) {
    return { index, args, transformReply, preserve };
  }

  const marker = `${DEDUP_MARKER_PREFIX}${idempotencyKey}`;
  const markerKey = keyPrefix === undefined
    ? marker
    : prefixKeys(keyPrefix, marker)[0];

  return {
    index,
    transformReply,
    preserve,
    idempotencyKey,
    args: ['EVAL', IDEMPOTENT_BATCH_SCRIPT, '1', markerKey, ...args]
  };
}

function classifySettlement<T>(
  entry: NormalizedEntry,
  settlement: { ok: true; value: unknown } | { ok: false; error: unknown },
  typeMapping: TypeMapping | undefined
): BatchWriteEntryResult<T> {
  if (settlement.ok) {
    let value = settlement.value;
    if (entry.transformReply) {
      value = entry.transformReply(value, entry.preserve, typeMapping);
    }
    return {
      index: entry.index,
      state: 'fulfilled',
      value: value as T,
      serverRejected: false,
      idempotencyKey: entry.idempotencyKey
    };
  }

  if (settlement.error instanceof ErrorReply) {
    return {
      index: entry.index,
      state: 'server-error',
      error: settlement.error,
      serverRejected: true,
      idempotencyKey: entry.idempotencyKey
    };
  }

  return {
    index: entry.index,
    state: 'unknown',
    error: settlement.error instanceof Error
      ? settlement.error
      : new Error(String(settlement.error)),
    serverRejected: false,
    idempotencyKey: entry.idempotencyKey
  };
}

async function runOnce<T>(
  host: BatchWriteHost,
  entries: ReadonlyArray<NormalizedEntry>
): Promise<Array<BatchWriteEntryResult<T>>> {
  if (entries.length === 0) return [];

  const promises = host.queue.addBatch(
    entries.map(entry => ({ args: entry.args })),
    {
      chainId: Symbol('Batch Write'),
      pipeline: true,
      timeout: host.commandTimeout,
      abortSignal: host.commandAbortSignal,
      rejectInFlight: host.commandRejectInFlight
    }
  );

  // One write schedules the whole encoded batch; the queue matches replies to
  // positions in wire order. Collecting every settlement (instead of Promise.all)
  // keeps all positions visible when one reply is an error or the socket dies.
  host.scheduleWrite();

  const settlements = await Promise.all(promises.map((promise, index) =>
    promise.then(
      value => ({ index, ok: true as const, value }),
      error => ({ index, ok: false as const, error })
    )
  ));

  return entries.map((entry, index) =>
    classifySettlement<T>(entry, settlements[index], host.typeMapping)
  );
}

function buildResult<T>(
  host: BatchWriteHost,
  allEntries: ReadonlyArray<NormalizedEntry>,
  results: Array<BatchWriteEntryResult<T>>,
  idempotencyKey: string | undefined,
  attempts: number
): BatchWriteResult<T> {
  const fulfilledCount = results.filter(result => result.state === 'fulfilled').length;
  const serverErrorCount = results.filter(result => result.state === 'server-error').length;
  const unknownCount = results.filter(result => result.state === 'unknown').length;
  const status: BatchWriteStatus = unknownCount > 0
    ? 'interrupted'
    : serverErrorCount > 0
      ? 'partial'
      : 'fulfilled';

  const result: BatchWriteResult<T> = {
    status,
    size: allEntries.length,
    results,
    fulfilledCount,
    serverErrorCount,
    unknownCount,
    idempotencyKey,
    interrupted: status === 'interrupted',
    attempts,
    retry: () => Promise.resolve(result)
  };

  result.retry = async () => {
    const unknownIndexes = results
      .filter(entryResult => entryResult.state === 'unknown')
      .map(entryResult => entryResult.index);

    if (unknownIndexes.length === 0) {
      return result;
    }

    const entriesByIndex = new Map(allEntries.map(entry => [entry.index, entry]));
    const retryEntries = unknownIndexes
      .map(index => entriesByIndex.get(index))
      .filter((entry): entry is NormalizedEntry => entry !== undefined);

    const retryResults = await runOnce<T>(host, retryEntries);
    const retryByIndex = new Map(retryResults.map(entryResult => [entryResult.index, entryResult]));

    const merged = results.map(entryResult => {
      const retried = retryByIndex.get(entryResult.index);
      return retried === undefined ? entryResult : retried;
    });

    return buildResult<T>(host, allEntries, merged, idempotencyKey, attempts + 1);
  };

  return result;
}

/**
 * Executes an ordered batch of write commands over one pipelined request and
 * adjudicates every position from its own reply settlement.
 *
 * Unlike `multi().execAsPipeline()`, a server error at one position never rejects
 * the whole call: the returned positional array reports each entry independently,
 * and a connection break mid-reply is reported as `status: 'interrupted'` with the
 * already-replied prefix adjudicated exactly and the un-replied suffix marked
 * `unknown`.
 */
export async function executeBatchWrite<T = unknown>(
  host: BatchWriteHost,
  input: BatchWriteInput,
  options: BatchWriteOptions = {}
): Promise<BatchWriteResult<T>> {
  const entries = input.map((item, index) =>
    normalizeEntry(item, index, options, host.keyPrefix)
  );
  const results = await runOnce<T>(host, entries);
  return buildResult<T>(host, entries, results, options.idempotencyKey, 1);
}
