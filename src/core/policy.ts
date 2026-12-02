/**
 * Reliability, idempotency, sync mode, and event classification policies.
 */

import { BusError } from './errors.js';

/**
 * L0_READ: Safe read-only query, freely retryable.
 * L1_CONFIG: Naturally idempotent config update with version check.
 * L2_RECORD: Durable Operation + DB unique constraint.
 * L3_SIDE_EFFECT: External side effect requiring Operation + reconciliation.
 */
export type IdempotencyLevel = 'L0_READ' | 'L1_CONFIG' | 'L2_RECORD' | 'L3_SIDE_EFFECT';

export type SyncMode = 'ON_DEMAND' | 'EVENT_DRIVEN' | 'POLLING_FALLBACK';

export type EventReliability =
  | 'invalidation'
  | 'state_change'
  | 'business_event'
  | 'telemetry'
  | 'stream_data';

export interface RetryPolicy {
  maxRetries: number;
  baseDelayMs: number;
  maxDelayMs: number;
  defaultDeadlineMs: number;
  respectRetryAfter: boolean;
}

export const DEFAULT_QUERY_RETRY_POLICY: RetryPolicy = {
  maxRetries: 3,
  baseDelayMs: 200,
  maxDelayMs: 1500,
  defaultDeadlineMs: 10_000,
  respectRetryAfter: true,
};

export const DEFAULT_COMMAND_RETRY_POLICY: RetryPolicy = {
  maxRetries: 3,
  baseDelayMs: 200,
  maxDelayMs: 1500,
  defaultDeadlineMs: 10_000,
  respectRetryAfter: true,
};

const RETRYABLE_ERROR_CODES = new Set([
  'RATE_LIMITED',
  'UNAVAILABLE',
  'DEADLINE_EXCEEDED',
  'CONNECTION_LOST',
]);

export interface RetrySafetyInput {
  kind: 'query' | 'command';
  error: BusError;
  safeToRetryQuery?: boolean;
  idempotency?: IdempotencyLevel;
  durableIdempotencyReady?: boolean;
}

/**
 * Determines whether an operation is safe to automatically retry.
 * Never retries auth, forbidden, invalid argument, conflict, idempotency mismatch, or aborted errors.
 * Never retries commands unless durable idempotency is confirmed ready (or L1_CONFIG).
 */
export function isSafeToRetry(input: RetrySafetyInput): boolean {
  const { error, kind } = input;
  if (!error.retryable || !RETRYABLE_ERROR_CODES.has(error.code)) {
    return false;
  }
  if (kind === 'query') {
    return input.safeToRetryQuery !== false;
  }
  const level = input.idempotency;
  if (level === 'L0_READ' || level === 'L1_CONFIG') {
    return true;
  }
  if (level === 'L2_RECORD') {
    return input.durableIdempotencyReady === true;
  }
  // L3_SIDE_EFFECT: only retry if request never reached execution (e.g. explicit 429/503 with outcome === 'failed').
  if (level === 'L3_SIDE_EFFECT') {
    return input.durableIdempotencyReady === true && error.outcome === 'failed';
  }
  return false;
}
