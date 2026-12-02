/**
 * Request context, tracing propagation, and deadline utilities.
 * Note: clientId is never a precondition for business calls; clientInstanceId is diagnostic-only.
 */

import { createSpanId, createTraceId, createUuidV4 } from './uuid.js';

export interface RequestContext {
  requestId: string;
  traceId: string;
  userId?: string;
  projectId?: string;
  clientInstanceId?: string;
  operationId?: string;
  deadline?: number;
  signal?: AbortSignal;
}

export interface RequestContextInit {
  requestId?: string;
  traceId?: string;
  userId?: string;
  projectId?: string;
  clientInstanceId?: string;
  operationId?: string;
  deadlineMs?: number;
  deadline?: number;
  signal?: AbortSignal;
  now?: () => number;
}

export function createRequestContext(init: RequestContextInit = {}): RequestContext {
  const now = init.now ?? Date.now;
  const deadline =
    init.deadline !== undefined
      ? init.deadline
      : init.deadlineMs !== undefined
        ? now() + init.deadlineMs
        : undefined;
  return {
    requestId: init.requestId ?? createUuidV4(),
    traceId: init.traceId ?? createTraceId(),
    userId: init.userId,
    projectId: init.projectId,
    clientInstanceId: init.clientInstanceId,
    operationId: init.operationId,
    deadline,
    signal: init.signal,
  };
}

export function remainingDeadlineMs(
  ctx: Pick<RequestContext, 'deadline'>,
  now: () => number = Date.now,
): number | undefined {
  if (ctx.deadline === undefined) return undefined;
  return Math.max(0, ctx.deadline - now());
}

export function formatTraceparent(traceId: string, spanId?: string): string {
  const normalizedTrace = traceId.replace(/-/g, '').padEnd(32, '0').slice(0, 32);
  const normalizedSpan = (spanId ?? createSpanId()).slice(0, 16);
  return `00-${normalizedTrace}-${normalizedSpan}-01`;
}

export function parseTraceparent(header: string | undefined): { traceId: string; spanId: string } | null {
  if (!header) return null;
  const parts = header.trim().split('-');
  if (parts.length !== 4) return null;
  const [, traceId, spanId] = parts;
  if (!/^[0-9a-f]{32}$/i.test(traceId) || !/^[0-9a-f]{16}$/i.test(spanId)) {
    return null;
  }
  return { traceId: traceId.toLowerCase(), spanId: spanId.toLowerCase() };
}
