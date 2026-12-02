/**
 * Equal Jitter backoff, sliding-window retry budget, and deadline-aware HTTP retry execution.
 */

import { BusError, toBusError } from '../core/errors.js';
import {
  DEFAULT_QUERY_RETRY_POLICY,
  IdempotencyLevel,
  isSafeToRetry,
  RetryPolicy,
} from '../core/policy.js';

export interface EqualJitterOptions {
  attempt: number;
  baseMs?: number;
  maxMs?: number;
  random?: () => number;
}

/**
 * Equal Jitter: cap = min(baseMs * 2^attempt, maxMs), delay = cap/2 + random() * (cap/2).
 */
export function computeEqualJitterDelayMs(options: EqualJitterOptions): number {
  const baseMs = options.baseMs ?? 1000;
  const maxMs = options.maxMs ?? 15_000;
  const rand = options.random ?? Math.random;
  const exp = Math.max(0, options.attempt);
  const cap = Math.min(baseMs * 2 ** exp, maxMs);
  return Math.round(cap / 2 + rand() * (cap / 2));
}

export class RetryBudget {
  private readonly timestamps: number[] = [];
  private readonly maxRetriesPerWindow: number;
  private readonly windowMs: number;
  private readonly now: () => number;

  constructor(options: { maxRetriesPerWindow?: number; windowMs?: number; now?: () => number } = {}) {
    this.maxRetriesPerWindow = options.maxRetriesPerWindow ?? 30;
    this.windowMs = options.windowMs ?? 10_000;
    this.now = options.now ?? Date.now;
  }

  private prune(current: number): void {
    const cutoff = current - this.windowMs;
    while (this.timestamps.length > 0 && this.timestamps[0] <= cutoff) {
      this.timestamps.shift();
    }
  }

  tryConsume(): boolean {
    const current = this.now();
    this.prune(current);
    if (this.timestamps.length >= this.maxRetriesPerWindow) {
      return false;
    }
    this.timestamps.push(current);
    return true;
  }

  remaining(): number {
    this.prune(this.now());
    return Math.max(0, this.maxRetriesPerWindow - this.timestamps.length);
  }
}

export interface RetryExecutionOptions {
  kind: 'query' | 'command';
  policy?: Partial<RetryPolicy>;
  safeToRetryQuery?: boolean;
  idempotency?: IdempotencyLevel;
  durableIdempotencyReady?: boolean;
  deadlineMs?: number;
  signal?: AbortSignal;
  budget?: RetryBudget;
  now?: () => number;
  sleep?: (ms: number, signal?: AbortSignal) => Promise<void>;
  random?: () => number;
  onRetry?: (info: { attempt: number; delayMs: number; error: BusError }) => void;
}

export function abortableSleep(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) {
    return Promise.reject(new BusError({ code: 'ABORTED', message: 'Operation aborted' }));
  }
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      reject(new BusError({ code: 'ABORTED', message: 'Operation aborted' }));
    };
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

function computeNextDelay(
  attempt: number,
  error: BusError,
  policy: RetryPolicy,
  random?: () => number,
): number {
  if (policy.respectRetryAfter && error.retryAfterMs !== undefined && error.retryAfterMs >= 0) {
    return error.retryAfterMs;
  }
  return computeEqualJitterDelayMs({
    attempt,
    baseMs: policy.baseDelayMs,
    maxMs: policy.maxDelayMs,
    random,
  });
}

export async function executeWithRetry<T>(
  fn: (attempt: number, remainingMs: number) => Promise<T>,
  options: RetryExecutionOptions,
): Promise<T> {
  const policy: RetryPolicy = { ...DEFAULT_QUERY_RETRY_POLICY, ...options.policy };
  const now = options.now ?? Date.now;
  const sleep = options.sleep ?? abortableSleep;
  const deadlineAt = now() + (options.deadlineMs ?? policy.defaultDeadlineMs);

  let attempt = 0;
  while (true) {
    if (options.signal?.aborted) {
      throw new BusError({ code: 'ABORTED', message: 'Request aborted' });
    }
    const remainingMs = deadlineAt - now();
    if (remainingMs <= 0) {
      throw new BusError({
        code: 'DEADLINE_EXCEEDED',
        message: 'Total request deadline exceeded',
        outcome: options.kind === 'command' ? 'unknown' : 'failed',
      });
    }

    try {
      return await fn(attempt, remainingMs);
    } catch (rawErr) {
      const error = toBusError(rawErr);
      if (attempt >= policy.maxRetries) throw error;
      if (!isSafeToRetry({ ...options, error })) throw error;
      if (options.budget && !options.budget.tryConsume()) throw error;

      const delayMs = computeNextDelay(attempt, error, policy, options.random);
      const timeLeft = deadlineAt - now();
      if (delayMs >= timeLeft) {
        throw error;
      }

      options.onRetry?.({ attempt: attempt + 1, delayMs, error });
      await sleep(delayMs, options.signal);
      attempt += 1;
    }
  }
}
