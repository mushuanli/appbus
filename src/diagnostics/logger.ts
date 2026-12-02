/**
 * Structured logger with automatic redaction of credentials, tokens, prompts, and raw payloads.
 */

export type LogLevel = 'debug' | 'info' | 'warn' | 'error';

export interface LogRecord {
  level: LogLevel;
  event: string;
  timestamp: number;
  requestId?: string;
  traceId?: string;
  operationId?: string;
  taskId?: string;
  streamId?: string;
  connectionGeneration?: number;
  transport?: string;
  scope?: string;
  reason?: string;
  durationMs?: number;
  outcome?: string;
  meta?: Record<string, unknown>;
}

export interface BusLogger {
  log(record: LogRecord): void;
}

const SENSITIVE_KEY_PATTERN =
  /(authorization|token|secret|password|cookie|credential|apikey|api_key|prompt|terminal.*data|raw.*body|payload|cert|privatekey)/i;

export function sanitizeMeta(
  meta: Record<string, unknown> | undefined,
): Record<string, unknown> | undefined {
  if (!meta) return undefined;
  const result: Record<string, unknown> = {};
  for (const [key, value] of Object.entries(meta)) {
    if (SENSITIVE_KEY_PATTERN.test(key)) {
      result[key] = '[REDACTED]';
    } else if (value && typeof value === 'object' && !Array.isArray(value)) {
      result[key] = sanitizeMeta(value as Record<string, unknown>);
    } else {
      result[key] = value;
    }
  }
  return result;
}

export function emitLog(
  logger: BusLogger | undefined,
  level: LogLevel,
  event: string,
  fields: Omit<LogRecord, 'level' | 'event' | 'timestamp'> = {},
): void {
  if (!logger) return;
  logger.log({
    ...fields,
    level,
    event,
    timestamp: Date.now(),
    meta: sanitizeMeta(fields.meta),
  });
}

export const noopLogger: BusLogger = {
  log() {
    // intentionally empty
  },
};
