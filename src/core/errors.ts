/**
 * Standardized AppBus error model, severity classification, and wire serialization.
 */

export type BusErrorCode =
  | 'AUTH_REQUIRED'
  | 'FORBIDDEN'
  | 'INVALID_ARGUMENT'
  | 'VERSION_UNSUPPORTED'
  | 'NOT_FOUND'
  | 'CONFLICT'
  | 'IDEMPOTENCY_MISMATCH'
  | 'OPERATION_IN_PROGRESS'
  | 'RATE_LIMITED'
  | 'UNAVAILABLE'
  | 'DEADLINE_EXCEEDED'
  | 'CONNECTION_LOST'
  | 'ABORTED'
  | 'CURSOR_EXPIRED'
  | 'EPOCH_CHANGED'
  | 'BACKPRESSURE_OVERFLOW'
  | 'INTERNAL_ERROR';

export type ErrorSeverity =
  | 'transient'
  | 'degraded'
  | 'resource'
  | 'auth'
  | 'protocol_incompatible'
  | 'fatal';

export type ErrorOutcome = 'failed' | 'unknown';

export interface BusErrorInit {
  code: BusErrorCode;
  message: string;
  retryable?: boolean;
  outcome?: ErrorOutcome;
  severity?: ErrorSeverity;
  httpStatus?: number;
  requestId?: string;
  operationId?: string;
  retryAfterMs?: number;
  details?: Record<string, unknown>;
  cause?: unknown;
}

export interface WireBusError {
  code: BusErrorCode;
  message: string;
  retryable: boolean;
  outcome: ErrorOutcome;
  severity: ErrorSeverity;
  requestId?: string;
  operationId?: string;
  retryAfterMs?: number;
  details?: Record<string, unknown>;
}

export interface WireErrorEnvelope {
  error: WireBusError;
}

interface ErrorDefaults {
  retryable: boolean;
  outcome: ErrorOutcome;
  severity: ErrorSeverity;
  httpStatus: number;
}

const ERROR_DEFAULTS: Record<BusErrorCode, ErrorDefaults> = {
  AUTH_REQUIRED: { retryable: false, outcome: 'failed', severity: 'auth', httpStatus: 401 },
  FORBIDDEN: { retryable: false, outcome: 'failed', severity: 'auth', httpStatus: 403 },
  INVALID_ARGUMENT: { retryable: false, outcome: 'failed', severity: 'resource', httpStatus: 400 },
  VERSION_UNSUPPORTED: { retryable: false, outcome: 'failed', severity: 'protocol_incompatible', httpStatus: 426 },
  NOT_FOUND: { retryable: false, outcome: 'failed', severity: 'resource', httpStatus: 404 },
  CONFLICT: { retryable: false, outcome: 'failed', severity: 'resource', httpStatus: 409 },
  IDEMPOTENCY_MISMATCH: { retryable: false, outcome: 'failed', severity: 'resource', httpStatus: 409 },
  OPERATION_IN_PROGRESS: { retryable: true, outcome: 'unknown', severity: 'transient', httpStatus: 202 },
  RATE_LIMITED: { retryable: true, outcome: 'failed', severity: 'transient', httpStatus: 429 },
  UNAVAILABLE: { retryable: true, outcome: 'failed', severity: 'degraded', httpStatus: 503 },
  DEADLINE_EXCEEDED: { retryable: true, outcome: 'unknown', severity: 'transient', httpStatus: 504 },
  CONNECTION_LOST: { retryable: true, outcome: 'unknown', severity: 'degraded', httpStatus: 503 },
  ABORTED: { retryable: false, outcome: 'unknown', severity: 'transient', httpStatus: 499 },
  CURSOR_EXPIRED: { retryable: true, outcome: 'failed', severity: 'degraded', httpStatus: 410 },
  EPOCH_CHANGED: { retryable: true, outcome: 'failed', severity: 'degraded', httpStatus: 409 },
  BACKPRESSURE_OVERFLOW: { retryable: true, outcome: 'failed', severity: 'degraded', httpStatus: 503 },
  INTERNAL_ERROR: { retryable: false, outcome: 'failed', severity: 'fatal', httpStatus: 500 },
};

const VALID_CODES = new Set<string>(Object.keys(ERROR_DEFAULTS));

export class BusError extends Error {
  readonly code: BusErrorCode;
  readonly retryable: boolean;
  readonly outcome: ErrorOutcome;
  readonly severity: ErrorSeverity;
  readonly httpStatus: number;
  readonly requestId?: string;
  readonly operationId?: string;
  readonly retryAfterMs?: number;
  readonly details?: Record<string, unknown>;

  constructor(init: BusErrorInit) {
    super(init.message, init.cause !== undefined ? { cause: init.cause } : undefined);
    this.name = 'BusError';
    const defaults = ERROR_DEFAULTS[init.code];
    this.code = init.code;
    this.retryable = init.retryable ?? defaults.retryable;
    this.outcome = init.outcome ?? defaults.outcome;
    this.severity = init.severity ?? defaults.severity;
    this.httpStatus = init.httpStatus ?? defaults.httpStatus;
    this.requestId = init.requestId;
    this.operationId = init.operationId;
    this.retryAfterMs = init.retryAfterMs;
    this.details = init.details;
  }

  toWire(): WireErrorEnvelope {
    const wire: WireBusError = {
      code: this.code,
      message: this.message,
      retryable: this.retryable,
      outcome: this.outcome,
      severity: this.severity,
    };
    if (this.requestId) wire.requestId = this.requestId;
    if (this.operationId) wire.operationId = this.operationId;
    if (this.retryAfterMs !== undefined) wire.retryAfterMs = this.retryAfterMs;
    if (this.details) wire.details = this.details;
    return { error: wire };
  }
}

export function isBusError(value: unknown): value is BusError {
  return value instanceof BusError;
}

export function isValidBusErrorCode(value: unknown): value is BusErrorCode {
  return typeof value === 'string' && VALID_CODES.has(value);
}

export function parseWireError(payload: unknown, httpStatus?: number): BusError | null {
  if (!payload || typeof payload !== 'object') return null;
  const err = (payload as Record<string, unknown>).error;
  if (!err || typeof err !== 'object') return null;
  const obj = err as Record<string, unknown>;
  if (!isValidBusErrorCode(obj.code) || typeof obj.message !== 'string') {
    return null;
  }
  return new BusError({
    code: obj.code,
    message: obj.message,
    retryable: typeof obj.retryable === 'boolean' ? obj.retryable : undefined,
    outcome: obj.outcome === 'unknown' || obj.outcome === 'failed' ? obj.outcome : undefined,
    severity: isSeverity(obj.severity) ? obj.severity : undefined,
    httpStatus,
    requestId: typeof obj.requestId === 'string' ? obj.requestId : undefined,
    operationId: typeof obj.operationId === 'string' ? obj.operationId : undefined,
    retryAfterMs: typeof obj.retryAfterMs === 'number' ? obj.retryAfterMs : undefined,
    details: obj.details && typeof obj.details === 'object' ? (obj.details as Record<string, unknown>) : undefined,
  });
}

function isSeverity(value: unknown): value is ErrorSeverity {
  return (
    value === 'transient' ||
    value === 'degraded' ||
    value === 'resource' ||
    value === 'auth' ||
    value === 'protocol_incompatible' ||
    value === 'fatal'
  );
}

export function httpStatusToBusErrorCode(status: number): BusErrorCode {
  if (status === 400 || status === 422) return 'INVALID_ARGUMENT';
  if (status === 401) return 'AUTH_REQUIRED';
  if (status === 403) return 'FORBIDDEN';
  if (status === 404) return 'NOT_FOUND';
  if (status === 409) return 'CONFLICT';
  if (status === 410) return 'CURSOR_EXPIRED';
  if (status === 426) return 'VERSION_UNSUPPORTED';
  if (status === 429) return 'RATE_LIMITED';
  if (status === 502 || status === 503) return 'UNAVAILABLE';
  if (status === 504) return 'DEADLINE_EXCEEDED';
  return 'INTERNAL_ERROR';
}

export function toBusError(
  err: unknown,
  fallback: Partial<BusErrorInit> = {},
): BusError {
  if (isBusError(err)) return err;
  if (err instanceof DOMException && err.name === 'AbortError') {
    return new BusError({
      code: 'ABORTED',
      message: err.message || 'Request aborted',
      ...fallback,
      cause: err,
    });
  }
  const message = err instanceof Error ? err.message : String(err);
  return new BusError({
    code: fallback.code ?? 'INTERNAL_ERROR',
    message,
    ...fallback,
    cause: err,
  });
}
