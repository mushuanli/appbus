/**
 * Correlation helpers linking traceId -> requestId / operationId / taskId / eventId / terminalId.
 */

import { formatTraceparent, parseTraceparent } from '../core/context.js';
import { createTraceId, createUuidV4 } from '../core/uuid.js';

export interface CorrelationIds {
  traceId: string;
  requestId: string;
  operationId?: string;
  taskId?: string;
  eventId?: string;
  terminalId?: string;
}

export function createCorrelationIds(
  partial: Partial<CorrelationIds> = {},
): CorrelationIds {
  return {
    traceId: partial.traceId ?? createTraceId(),
    requestId: partial.requestId ?? createUuidV4(),
    operationId: partial.operationId,
    taskId: partial.taskId,
    eventId: partial.eventId,
    terminalId: partial.terminalId,
  };
}

export function extractTraceIdFromHeaders(
  headers: Record<string, string | undefined>,
): string {
  const traceparent = headers['traceparent'] ?? headers['Traceparent'];
  const parsed = parseTraceparent(traceparent);
  return parsed?.traceId ?? createTraceId();
}

export function buildTraceHeaders(ids: Pick<CorrelationIds, 'traceId' | 'requestId' | 'operationId'>): Record<string, string> {
  const headers: Record<string, string> = {
    'x-request-id': ids.requestId,
    traceparent: formatTraceparent(ids.traceId),
  };
  if (ids.operationId) {
    headers['Idempotency-Key'] = ids.operationId;
  }
  return headers;
}
