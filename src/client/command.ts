/**
 * Durable command execution with strict operationId, idempotency enforcement,
 * automatic operation reconciliation on response loss, and explicit unknown outcome preservation.
 */

import {
  CommandInput,
  CommandKey,
  CommandOptions,
  CommandOutput,
  Contract,
  Operation,
  validateSchema,
} from '../core/contracts.js';
import { createRequestContext } from '../core/context.js';
import { BusError, toBusError } from '../core/errors.js';
import { DEFAULT_COMMAND_RETRY_POLICY, RetryPolicy } from '../core/policy.js';
import { BusLogger, emitLog } from '../diagnostics/logger.js';
import { BusMetrics } from '../diagnostics/metrics.js';
import { executeWithRetry, RetryBudget } from '../reliability/retry.js';
import { AppBusHttpTransport } from '../transports/http.js';

export interface CommandExecutorDeps<C extends Contract> {
  contract: C;
  transport: AppBusHttpTransport;
  durableIdempotencyReady: () => boolean;
  reconcileUnknownOutcome?: boolean;
  retryPolicy?: Partial<RetryPolicy>;
  retryBudget?: RetryBudget;
  logger?: BusLogger;
  metrics?: BusMetrics;
  now?: () => number;
  sleep?: (ms: number, signal?: AbortSignal) => Promise<void>;
  random?: () => number;
}

export async function executeCommand<C extends Contract, K extends CommandKey<C>>(
  deps: CommandExecutorDeps<C>,
  key: K,
  input: CommandInput<C, K>,
  opt: CommandOptions,
): Promise<Operation<CommandOutput<C, K>>> {
  const def = deps.contract.commands[key];
  if (!def) {
    throw new BusError({
      code: 'INVALID_ARGUMENT',
      message: `Unregistered command method: ${String(key)}`,
    });
  }
  if (!opt || typeof opt.operationId !== 'string' || opt.operationId.trim() === '') {
    throw new BusError({
      code: 'INVALID_ARGUMENT',
      message: `Command ${key} requires a non-empty operationId`,
    });
  }

  const parsedInput = validateSchema(def.input, input, `command:${key}:input`);
  const now = deps.now ?? Date.now;
  const startedAt = now();
  const deadlineMs = opt.deadlineMs ?? def.deadlineMs ?? DEFAULT_COMMAND_RETRY_POLICY.defaultDeadlineMs;
  const ctx = createRequestContext({
    traceId: opt.traceId,
    projectId: opt.projectId,
    operationId: opt.operationId,
    deadlineMs,
    signal: opt.signal,
    now,
  });

  try {
    const op = await executeWithRetry(
      (_attempt, remainingMs) =>
        deps.transport.command<unknown>(key, parsedInput, {
          requestId: ctx.requestId,
          traceId: ctx.traceId,
          operationId: opt.operationId,
          signal: ctx.signal,
          timeoutMs: remainingMs,
        }),
      {
        kind: 'command',
        policy: deps.retryPolicy,
        idempotency: def.idempotency,
        durableIdempotencyReady: deps.durableIdempotencyReady(),
        deadlineMs,
        signal: ctx.signal,
        budget: deps.retryBudget,
        now,
        sleep: deps.sleep,
        random: deps.random,
        onRetry: ({ attempt, delayMs, error }) => {
          deps.metrics?.incCounter('bus_retry_total', { kind: 'command', code: error.code });
          emitLog(deps.logger, 'warn', 'bus.command.retry', {
            requestId: ctx.requestId,
            traceId: ctx.traceId,
            operationId: opt.operationId,
            transport: 'http',
            reason: error.code,
            meta: { method: key, attempt, delayMs },
          });
        },
      },
    );

    if (op.status === 'succeeded' && op.result !== undefined) {
      op.result = validateSchema(def.output, op.result, `command:${key}:output`);
    }
    deps.metrics?.observeHistogram('bus_request_duration_seconds', (now() - startedAt) / 1000, {
      kind: 'command',
      outcome: op.status,
    });
    return op as Operation<CommandOutput<C, K>>;
  } catch (rawErr) {
    const err = toBusError(rawErr, { requestId: ctx.requestId, operationId: opt.operationId });
    if (err.code === 'IDEMPOTENCY_MISMATCH') {
      deps.metrics?.incCounter('bus_idempotency_conflict_total', { module: key });
    }
    if (err.outcome === 'unknown') {
      return await handleUnknownOutcome(deps, key, opt, ctx, err, startedAt, now);
    }
    emitLog(deps.logger, 'error', 'bus.command.failed', {
      requestId: ctx.requestId,
      traceId: ctx.traceId,
      operationId: opt.operationId,
      transport: 'http',
      reason: err.code,
      durationMs: now() - startedAt,
      outcome: err.outcome,
      meta: { method: key },
    });
    throw err;
  }
}

async function handleUnknownOutcome<C extends Contract, K extends CommandKey<C>>(
  deps: CommandExecutorDeps<C>,
  key: K,
  opt: CommandOptions,
  ctx: { requestId: string; traceId: string; signal?: AbortSignal },
  err: BusError,
  startedAt: number,
  now: () => number,
): Promise<Operation<CommandOutput<C, K>>> {
  if (deps.reconcileUnknownOutcome !== false && !ctx.signal?.aborted) {
    try {
      const reconciled = await deps.transport.getOperation<unknown>(opt.operationId, {
        requestId: ctx.requestId,
        traceId: ctx.traceId,
        operationId: opt.operationId,
        signal: ctx.signal,
        timeoutMs: 3000,
      });
      if (reconciled.status === 'succeeded' && reconciled.result !== undefined) {
        reconciled.result = validateSchema(
          deps.contract.commands[key].output,
          reconciled.result,
          `command:${key}:output`,
        );
      }
      return reconciled as Operation<CommandOutput<C, K>>;
    } catch {
      // 404 or network error during reconciliation does not prove the command never ran.
    }
  }

  deps.metrics?.incCounter('bus_operation_unknown_total', { module: key, code: err.code });
  emitLog(deps.logger, 'warn', 'bus.command.unknown', {
    requestId: ctx.requestId,
    traceId: ctx.traceId,
    operationId: opt.operationId,
    transport: 'http',
    reason: err.code,
    durationMs: now() - startedAt,
    outcome: 'unknown',
    meta: { method: key },
  });

  return {
    operationId: opt.operationId,
    status: 'unknown',
    error: err,
  };
}
