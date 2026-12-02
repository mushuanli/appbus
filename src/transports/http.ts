/**
 * Browser/Node fetch-based HTTP transport adapter.
 * Maps wire errors, Retry-After, network loss, and request tracing headers cleanly.
 */

import {
  APPBUS_PROTOCOL_VERSION,
  BusCapabilities,
  Cursor,
  EventEnvelope,
  Operation,
  ResyncFrame,
  TerminalGapFrame,
  TerminalOutputChunk,
} from '../core/contracts.js';
import {
  BusError,
  httpStatusToBusErrorCode,
  parseWireError,
} from '../core/errors.js';
import { buildTraceHeaders } from '../diagnostics/tracing.js';

export interface EventBatchResponse {
  streamEpoch: string;
  events: EventEnvelope[];
  resync?: ResyncFrame;
  nextCursor?: Cursor;
}

export interface StreamOutputPage {
  generation: string;
  chunks: TerminalOutputChunk[];
  gap?: TerminalGapFrame;
  nextOffset: string;
}

export interface TransportRequestMeta {
  requestId: string;
  traceId: string;
  operationId?: string;
  signal?: AbortSignal;
  timeoutMs?: number;
}

export interface AppBusHttpTransport {
  capabilities(meta: TransportRequestMeta): Promise<BusCapabilities>;
  query<TOut>(method: string, input: unknown, meta: TransportRequestMeta): Promise<TOut>;
  command<TOut>(method: string, input: unknown, meta: TransportRequestMeta): Promise<Operation<TOut>>;
  getOperation<TOut>(operationId: string, meta: TransportRequestMeta): Promise<Operation<TOut>>;
  pollEvents(
    params: { after?: Cursor; streamEpoch?: string; scopes?: string[]; waitMs?: number },
    meta: TransportRequestMeta,
  ): Promise<EventBatchResponse>;
  readStreamOutput(
    resourceId: string,
    cursor: string | undefined,
    meta: TransportRequestMeta,
  ): Promise<StreamOutputPage>;
  sendStreamInput(
    resourceId: string,
    input: unknown,
    meta: TransportRequestMeta,
  ): Promise<void>;
  probeHealth?(signal?: AbortSignal): Promise<boolean>;
}

export interface FetchHttpTransportOptions {
  baseUrl: string;
  fetchImpl?: typeof fetch;
  defaultHeaders?: Record<string, string> | (() => Record<string, string>);
  apiPrefix?: string;
}

export function parseRetryAfterMs(header: string | null, nowMs = Date.now()): number | undefined {
  if (!header) return undefined;
  const trimmed = header.trim();
  const seconds = Number(trimmed);
  if (Number.isFinite(seconds) && seconds >= 0) {
    return Math.round(seconds * 1000);
  }
  const dateMs = Date.parse(trimmed);
  if (!Number.isNaN(dateMs)) {
    return Math.max(0, dateMs - nowMs);
  }
  return undefined;
}

function createAttemptSignal(
  parent?: AbortSignal,
  timeoutMs?: number,
): { signal: AbortSignal; cleanup: () => void; didTimeout: () => boolean } {
  const controller = new AbortController();
  let timedOut = false;
  let timer: ReturnType<typeof setTimeout> | undefined;

  const onParentAbort = () => controller.abort();
  if (parent) {
    if (parent.aborted) {
      controller.abort();
    } else {
      parent.addEventListener('abort', onParentAbort, { once: true });
    }
  }
  if (timeoutMs !== undefined && timeoutMs > 0) {
    timer = setTimeout(() => {
      timedOut = true;
      controller.abort();
    }, timeoutMs);
  }

  return {
    signal: controller.signal,
    didTimeout: () => timedOut,
    cleanup: () => {
      if (timer) clearTimeout(timer);
      parent?.removeEventListener('abort', onParentAbort);
    },
  };
}

function isNetworkFetchError(err: unknown): boolean {
  if (!(err instanceof TypeError)) return false;
  const msg = err.message.toLowerCase();
  return (
    msg.includes('fetch') ||
    msg.includes('network') ||
    msg.includes('connection') ||
    msg.includes('ssl') ||
    msg.includes('econn') ||
    msg.includes('socket') ||
    msg.includes('load failed')
  );
}

export class FetchHttpTransport implements AppBusHttpTransport {
  private readonly baseUrl: string;
  private readonly apiPrefix: string;
  private readonly fetchImpl: typeof fetch;
  private readonly defaultHeaders?: Record<string, string> | (() => Record<string, string>);

  constructor(options: FetchHttpTransportOptions) {
    this.baseUrl = options.baseUrl.replace(/\/+$/, '');
    this.apiPrefix = (options.apiPrefix ?? '/api/v1').replace(/\/+$/, '');
    this.fetchImpl = options.fetchImpl ?? globalThis.fetch.bind(globalThis);
    this.defaultHeaders = options.defaultHeaders;
  }

  capabilities(meta: TransportRequestMeta): Promise<BusCapabilities> {
    return this.requestJson('GET', `${this.apiPrefix}/bus/capabilities`, undefined, meta, false);
  }

  query<TOut>(method: string, input: unknown, meta: TransportRequestMeta): Promise<TOut> {
    const path = `${this.apiPrefix}/bus/query/${encodeURIComponent(method)}`;
    return this.requestJson('POST', path, input, meta, false);
  }

  command<TOut>(method: string, input: unknown, meta: TransportRequestMeta): Promise<Operation<TOut>> {
    if (!meta.operationId) {
      return Promise.reject(
        new BusError({ code: 'INVALID_ARGUMENT', message: 'Command requires operationId' }),
      );
    }
    const path = `${this.apiPrefix}/bus/command/${encodeURIComponent(method)}`;
    return this.requestJson('POST', path, input, meta, true);
  }

  getOperation<TOut>(operationId: string, meta: TransportRequestMeta): Promise<Operation<TOut>> {
    const path = `${this.apiPrefix}/operations/${encodeURIComponent(operationId)}`;
    return this.requestJson('GET', path, undefined, meta, false);
  }

  pollEvents(
    params: { after?: Cursor; streamEpoch?: string; scopes?: string[]; waitMs?: number },
    meta: TransportRequestMeta,
  ): Promise<EventBatchResponse> {
    const qs = new URLSearchParams();
    if (params.after) qs.set('after', params.after);
    if (params.streamEpoch) qs.set('epoch', params.streamEpoch);
    if (params.scopes?.length) qs.set('scopes', params.scopes.join(','));
    if (params.waitMs !== undefined) qs.set('waitMs', String(params.waitMs));
    const queryStr = qs.toString();
    const path = `${this.apiPrefix}/bus/event-batch${queryStr ? `?${queryStr}` : ''}`;
    return this.requestJson('GET', path, undefined, meta, false);
  }

  readStreamOutput(
    resourceId: string,
    cursor: string | undefined,
    meta: TransportRequestMeta,
  ): Promise<StreamOutputPage> {
    const qs = cursor ? `?cursor=${encodeURIComponent(cursor)}` : '';
    const path = `${this.apiPrefix}/terminals/${encodeURIComponent(resourceId)}/output${qs}`;
    return this.requestJson('GET', path, undefined, meta, false);
  }

  async sendStreamInput(
    resourceId: string,
    input: unknown,
    meta: TransportRequestMeta,
  ): Promise<void> {
    const path = `${this.apiPrefix}/terminals/${encodeURIComponent(resourceId)}/input`;
    await this.requestJson('POST', path, input, meta, true);
  }

  async probeHealth(signal?: AbortSignal): Promise<boolean> {
    try {
      const res = await this.fetchImpl(`${this.baseUrl}${this.apiPrefix}/bus/capabilities`, {
        method: 'GET',
        headers: this.resolveHeaders(),
        signal,
      });
      return res.ok;
    } catch {
      return false;
    }
  }

  private resolveHeaders(): Record<string, string> {
    const base =
      typeof this.defaultHeaders === 'function'
        ? this.defaultHeaders()
        : { ...(this.defaultHeaders ?? {}) };
    base['x-appbus-version'] = String(APPBUS_PROTOCOL_VERSION);
    return base;
  }

  private async requestJson<T>(
    method: string,
    path: string,
    body: unknown,
    meta: TransportRequestMeta,
    isMutation: boolean,
  ): Promise<T> {
    const headers: Record<string, string> = {
      ...this.resolveHeaders(),
      ...buildTraceHeaders(meta),
      accept: 'application/json',
    };
    if (body !== undefined) {
      headers['content-type'] = 'application/json';
    }

    const attempt = createAttemptSignal(meta.signal, meta.timeoutMs);
    try {
      const response = await this.fetchImpl(`${this.baseUrl}${path}`, {
        method,
        headers,
        body: body !== undefined ? JSON.stringify(body) : undefined,
        signal: attempt.signal,
      });
      return await this.parseResponse<T>(response, meta, isMutation);
    } catch (err) {
      if (err instanceof BusError) throw err;
      if (attempt.didTimeout()) {
        throw new BusError({
          code: 'DEADLINE_EXCEEDED',
          message: `HTTP request timed out: ${method} ${path}`,
          outcome: isMutation ? 'unknown' : 'failed',
          requestId: meta.requestId,
          operationId: meta.operationId,
          cause: err,
        });
      }
      if (meta.signal?.aborted) {
        throw new BusError({
          code: 'ABORTED',
          message: 'HTTP request aborted',
          outcome: isMutation ? 'unknown' : 'failed',
          requestId: meta.requestId,
          operationId: meta.operationId,
          cause: err,
        });
      }
      if (isNetworkFetchError(err)) {
        throw new BusError({
          code: 'CONNECTION_LOST',
          message: err instanceof Error ? err.message : 'Network connection lost',
          outcome: isMutation ? 'unknown' : 'failed',
          requestId: meta.requestId,
          operationId: meta.operationId,
          cause: err,
        });
      }
      throw new BusError({
        code: 'INTERNAL_ERROR',
        message: err instanceof Error ? err.message : String(err),
        outcome: isMutation ? 'unknown' : 'failed',
        requestId: meta.requestId,
        operationId: meta.operationId,
        cause: err,
      });
    } finally {
      attempt.cleanup();
    }
  }

  private async parseResponse<T>(
    response: Response,
    meta: TransportRequestMeta,
    isMutation: boolean,
  ): Promise<T> {
    if (response.ok && !isMutation && response.headers.get('content-type') === 'application/octet-stream') {
      const data = await this.readResponseBody(response.arrayBuffer(), meta, false);
      return {data, mimeType: response.headers.get('x-appbus-binary-mime-type') ?? undefined} as T;
    }
    const text = await this.readResponseBody(response.text(), meta, isMutation);

    if (response.ok) {
      return (text.length > 0 ? this.safeJsonParse(text, meta, isMutation) : undefined) as T;
    }

    let parsed: unknown;
    try {parsed = JSON.parse(text);} catch { /* Proxies may send a non-JSON HTTP error. */ }
    const retryAfterMs = parseRetryAfterMs(response.headers.get('retry-after'));
    const wireErr = parseWireError(parsed, response.status);
    if (wireErr) {
      if (retryAfterMs !== undefined && wireErr.retryAfterMs === undefined) {
        throw new BusError({ ...wireErr, retryAfterMs, httpStatus: response.status });
      }
      throw wireErr;
    }

    const code = httpStatusToBusErrorCode(response.status);
    throw new BusError({
      code,
      message: `HTTP ${response.status} ${response.statusText}`,
      httpStatus: response.status,
      retryAfterMs,
      outcome: isMutation && (response.status >= 500 || response.status === 408) ? 'unknown' : 'failed',
      requestId: meta.requestId,
      operationId: meta.operationId,
    });
  }

  private async readResponseBody<T>(read: Promise<T>, meta: TransportRequestMeta, isMutation: boolean): Promise<T> {
    try {return await read;}
    catch (err) {
      throw new BusError({
        code: 'CONNECTION_LOST',
        message: 'Failed to read HTTP response body',
        outcome: isMutation ? 'unknown' : 'failed',
        requestId: meta.requestId,
        operationId: meta.operationId,
        cause: err,
      });
    }
  }

  private safeJsonParse(text: string, meta: TransportRequestMeta, isMutation: boolean): unknown {
    try {
      return JSON.parse(text);
    } catch (err) {
      throw new BusError({
        code: 'INTERNAL_ERROR',
        message: 'Invalid JSON response from server',
        outcome: isMutation ? 'unknown' : 'failed',
        requestId: meta.requestId,
        operationId: meta.operationId,
        cause: err,
      });
    }
  }
}
