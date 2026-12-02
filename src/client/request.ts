/**
 * Typed query execution with schema validation, deadline enforcement, and safe retry.
 */

import {
  CallOptions,
  Contract,
  QueryInput,
  QueryKey,
  QueryOutput,
  validateSchema,
} from '../core/contracts.js';
import { createRequestContext } from '../core/context.js';
import { BusError, toBusError } from '../core/errors.js';
import { DEFAULT_QUERY_RETRY_POLICY, RetryPolicy } from '../core/policy.js';
import { BusLogger, emitLog } from '../diagnostics/logger.js';
import { BusMetrics } from '../diagnostics/metrics.js';
import { executeWithRetry, RetryBudget } from '../reliability/retry.js';
import { AppBusHttpTransport } from '../transports/http.js';

export interface QueryExecutorDeps<C extends Contract> {
  contract: C;
  transport: AppBusHttpTransport;
  retryPolicy?: Partial<RetryPolicy>;
  retryBudget?: RetryBudget;
  logger?: BusLogger;
  metrics?: BusMetrics;
  now?: () => number;
  sleep?: (ms: number, signal?: AbortSignal) => Promise<void>;
  random?: () => number;
}

export async function executeQuery<C extends Contract, K extends QueryKey<C>>(
  deps: QueryExecutorDeps<C>,
  key: K,
  input: QueryInput<C, K>,
  opt: CallOptions = {},
): Promise<QueryOutput<C, K>> {
  const def = deps.contract.queries[key];
  if (!def) {
    throw new BusError({
      code: 'INVALID_ARGUMENT',
      message: `Unregistered query method: ${String(key)}`,
    });
  }

  const parsedInput = validateSchema(def.input, input, `query:${key}:input`);
  const now = deps.now ?? Date.now;
  const startedAt = now();
  const deadlineMs = opt.deadlineMs ?? def.deadlineMs ?? DEFAULT_QUERY_RETRY_POLICY.defaultDeadlineMs;
  const ctx = createRequestContext({
    traceId: opt.traceId,
    projectId: opt.projectId,
    deadlineMs,
    signal: opt.signal,
    now,
  });

  try {
    const rawOutput = await executeWithRetry(
      (_attempt, remainingMs) =>
        deps.transport.query<unknown>(key, parsedInput, {
          requestId: ctx.requestId,
          traceId: ctx.traceId,
          signal: ctx.signal,
          timeoutMs: remainingMs,
        }),
      {
        kind: 'query',
        policy: deps.retryPolicy,
        safeToRetryQuery: def.safeToRetry,
        deadlineMs,
        signal: ctx.signal,
        budget: deps.retryBudget,
        now,
        sleep: deps.sleep,
        random: deps.random,
        onRetry: ({ attempt, delayMs, error }) => {
          deps.metrics?.incCounter('bus_retry_total', { kind: 'query', code: error.code });
          emitLog(deps.logger, 'warn', 'bus.query.retry', {
            requestId: ctx.requestId,
            traceId: ctx.traceId,
            transport: 'http',
            reason: error.code,
            meta: { method: key, attempt, delayMs },
          });
        },
      },
    );

    const validated = validateSchema(def.output, rawOutput, `query:${key}:output`);
    const durationSec = (now() - startedAt) / 1000;
    deps.metrics?.observeHistogram('bus_request_duration_seconds', durationSec, {
      kind: 'query',
      outcome: 'ok',
    });
    return validated as QueryOutput<C, K>;
  } catch (rawErr) {
    const err = toBusError(rawErr, { requestId: ctx.requestId });
    const durationSec = (now() - startedAt) / 1000;
    deps.metrics?.observeHistogram('bus_request_duration_seconds', durationSec, {
      kind: 'query',
      outcome: err.outcome,
      code: err.code,
    });
    emitLog(deps.logger, 'error', 'bus.query.failed', {
      requestId: ctx.requestId,
      traceId: ctx.traceId,
      transport: 'http',
      reason: err.code,
      durationMs: now() - startedAt,
      outcome: err.outcome,
      meta: { method: key },
    });
    throw err;
  }
}
