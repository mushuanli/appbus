/**
 * Framework-agnostic AppBus server router (Control Plane + Operation query + Event batch).
 * Enforces contract whitelist (no reflection), object-level authorization, schema validation,
 * request size limits, concurrency quotas, and durable Operation idempotency.
 */

import {
  APPBUS_PROTOCOL_VERSION,
  BusCapabilities,
  CommandInput,
  CommandKey,
  CommandOutput,
  Contract,
  Operation,
  QueryInput,
  QueryKey,
  QueryOutput,
  validateSchema,
} from '../core/contracts.js';
import { createRequestContext, RequestContext } from '../core/context.js';
import { BusError, toBusError } from '../core/errors.js';
import { BusLogger, emitLog } from '../diagnostics/logger.js';
import { BusMetrics } from '../diagnostics/metrics.js';
import { extractTraceIdFromHeaders } from '../diagnostics/tracing.js';
import {
  allowAllAuthorizer,
  AuthContext,
  Authorizer,
  computeRequestHash,
  EventSourcePort,
  OperationStore,
  StreamSourcePort,
} from './ports.js';

export interface ServerRequest {
  method: string;
  path: string;
  query?: Record<string, string | undefined>;
  headers: Record<string, string | undefined>;
  body?: unknown;
  rawBodyBytes?: number;
  auth: AuthContext | null;
  signal?: AbortSignal;
}

export interface ServerResponse {
  status: number;
  headers: Record<string, string>;
  body: unknown;
}

export type QueryHandler<C extends Contract, K extends QueryKey<C>> = (
  input: QueryInput<C, K>,
  ctx: RequestContext & { auth: AuthContext },
) => Promise<QueryOutput<C, K>> | QueryOutput<C, K>;

export type CommandHandler<C extends Contract, K extends CommandKey<C>> = (
  input: CommandInput<C, K>,
  ctx: RequestContext & { auth: AuthContext; operationId: string },
) =>
  | Promise<CommandOutput<C, K> | { async: true; taskId?: string }>
  | CommandOutput<C, K>
  | { async: true; taskId?: string };

export interface AppBusServerOptions<C extends Contract> {
  contract: C;
  apiPrefix?: string;
  authorizer?: Authorizer;
  operationStore: OperationStore;
  eventSource?: EventSourcePort;
  streamSource?: StreamSourcePort;
  maxBodyBytes?: number;
  maxConcurrentRequestsPerUser?: number;
  logger?: BusLogger;
  metrics?: BusMetrics;
}

export class AppBusServerRouter<C extends Contract> {
  private readonly apiPrefix: string;
  private readonly authorizer: Authorizer;
  private readonly maxBodyBytes: number;
  private readonly maxConcurrentPerUser: number;
  private readonly inflightByUser = new Map<string, number>();
  private readonly queryHandlers = new Map<string, QueryHandler<C, any>>();
  private readonly commandHandlers = new Map<string, CommandHandler<C, any>>();

  constructor(private readonly options: AppBusServerOptions<C>) {
    this.apiPrefix = (options.apiPrefix ?? '/api/v1').replace(/\/+$/, '');
    this.authorizer = options.authorizer ?? allowAllAuthorizer;
    this.maxBodyBytes = options.maxBodyBytes ?? 2 * 1024 * 1024;
    this.maxConcurrentPerUser = options.maxConcurrentRequestsPerUser ?? 64;
  }

  registerQuery<K extends QueryKey<C>>(key: K, handler: QueryHandler<C, K>): this {
    if (!this.options.contract.queries[key]) {
      throw new BusError({
        code: 'INVALID_ARGUMENT',
        message: `Cannot register unknown query: ${String(key)}`,
      });
    }
    this.queryHandlers.set(key, handler);
    return this;
  }

  registerCommand<K extends CommandKey<C>>(key: K, handler: CommandHandler<C, K>): this {
    if (!this.options.contract.commands[key]) {
      throw new BusError({
        code: 'INVALID_ARGUMENT',
        message: `Cannot register unknown command: ${String(key)}`,
      });
    }
    this.commandHandlers.set(key, handler);
    return this;
  }

  getCapabilities(): BusCapabilities {
    return {
      protocolVersion: this.options.contract.protocolVersion ?? APPBUS_PROTOCOL_VERSION,
      transports: ['http', 'sse', 'polling'],
      durableIdempotency: this.options.operationStore.durable,
      features: {
        resync: Boolean(this.options.eventSource),
        eventBatch: Boolean(this.options.eventSource),
        dedicatedStreams: Boolean(this.options.streamSource),
      },
    };
  }

  async handle(req: ServerRequest): Promise<ServerResponse> {
    const requestId = req.headers['x-request-id'] ?? createRequestContext().requestId;
    const traceId = extractTraceIdFromHeaders(req.headers);
    const startedAt = Date.now();

    try {
      this.checkProtocolVersion(req.headers);
      if (!req.auth) {
        throw new BusError({
          code: 'AUTH_REQUIRED',
          message: 'Authentication context required',
          requestId,
        });
      }

      if (req.rawBodyBytes !== undefined && req.rawBodyBytes > this.maxBodyBytes) {
        throw new BusError({
          code: 'INVALID_ARGUMENT',
          message: `Request body exceeds limit of ${this.maxBodyBytes} bytes`,
          requestId,
        });
      }

      this.acquireUserQuota(req.auth.userId, requestId);
      try {
        return await this.dispatch(req, req.auth, requestId, traceId);
      } finally {
        this.releaseUserQuota(req.auth.userId);
      }
    } catch (rawErr) {
      const err = toBusError(rawErr, { requestId });
      emitLog(this.options.logger, 'warn', 'bus.server.error', {
        requestId,
        traceId,
        operationId: err.operationId,
        reason: err.code,
        durationMs: Date.now() - startedAt,
        outcome: err.outcome,
        meta: { method: req.method, path: req.path },
      });
      const headers: Record<string, string> = {
        'content-type': 'application/json',
        'x-request-id': requestId,
      };
      if (err.retryAfterMs !== undefined) {
        headers['retry-after'] = String(Math.ceil(err.retryAfterMs / 1000));
      }
      return {
        status: err.httpStatus,
        headers,
        body: err.toWire(),
      };
    }
  }

  private async dispatch(
    req: ServerRequest,
    auth: AuthContext,
    requestId: string,
    traceId: string,
  ): Promise<ServerResponse> {
    const path = req.path.split('?')[0];
    const method = req.method.toUpperCase();

    if (method === 'GET' && path === `${this.apiPrefix}/bus/capabilities`) {
      return this.json(200, requestId, this.getCapabilities());
    }

    const queryPrefix = `${this.apiPrefix}/bus/query/`;
    if (method === 'POST' && path.startsWith(queryPrefix)) {
      const name = decodeURIComponent(path.slice(queryPrefix.length));
      return await this.handleQuery(name, req, auth, requestId, traceId);
    }

    const cmdPrefix = `${this.apiPrefix}/bus/command/`;
    if (method === 'POST' && path.startsWith(cmdPrefix)) {
      const name = decodeURIComponent(path.slice(cmdPrefix.length));
      return await this.handleCommand(name, req, auth, requestId, traceId);
    }

    const opPrefix = `${this.apiPrefix}/operations/`;
    if (method === 'GET' && path.startsWith(opPrefix)) {
      const operationId = decodeURIComponent(path.slice(opPrefix.length));
      return await this.handleGetOperation(operationId, auth, requestId);
    }

    if (method === 'GET' && path === `${this.apiPrefix}/bus/event-batch`) {
      return await this.handleEventBatch(req, auth, requestId);
    }

    const termOutputMatch = path.match(new RegExp(`^${escapeRegex(this.apiPrefix)}/terminals/([^/]+)/output$`));
    if (method === 'GET' && termOutputMatch) {
      return await this.handleTerminalOutput(decodeURIComponent(termOutputMatch[1]), req, auth, requestId);
    }

    const termInputMatch = path.match(new RegExp(`^${escapeRegex(this.apiPrefix)}/terminals/([^/]+)/input$`));
    if (method === 'POST' && termInputMatch) {
      return await this.handleTerminalInput(decodeURIComponent(termInputMatch[1]), req, auth, requestId);
    }

    throw new BusError({ code: 'NOT_FOUND', message: `Unknown route: ${method} ${path}`, requestId });
  }

  private async handleQuery(
    name: string,
    req: ServerRequest,
    auth: AuthContext,
    requestId: string,
    traceId: string,
  ): Promise<ServerResponse> {
    const def = this.options.contract.queries[name];
    const handler = this.queryHandlers.get(name);
    if (!def || !handler) {
      throw new BusError({ code: 'NOT_FOUND', message: `Query not registered: ${name}`, requestId });
    }
    await this.enforceAuth(auth, { kind: 'query', target: name }, def.authScope, requestId);

    const parsedInput = validateSchema(def.input, req.body, `query:${name}:input`);
    const ctx = {
      ...createRequestContext({ requestId, traceId, userId: auth.userId, signal: req.signal }),
      auth,
    };
    const result = await handler(parsedInput, ctx);
    const validatedOutput = validateSchema(def.output, result, `query:${name}:output`);
    return this.json(200, requestId, validatedOutput);
  }

  private async handleCommand(
    name: string,
    req: ServerRequest,
    auth: AuthContext,
    requestId: string,
    traceId: string,
  ): Promise<ServerResponse> {
    const def = this.options.contract.commands[name];
    const handler = this.commandHandlers.get(name);
    if (!def || !handler) {
      throw new BusError({ code: 'NOT_FOUND', message: `Command not registered: ${name}`, requestId });
    }

    const operationId = req.headers['idempotency-key'] ?? req.headers['Idempotency-Key'];
    if (!operationId || operationId.trim() === '') {
      throw new BusError({
        code: 'INVALID_ARGUMENT',
        message: 'Idempotency-Key header is required for commands',
        requestId,
      });
    }

    const resourceScope = def.authScope ?? name;
    await this.enforceAuth(auth, { kind: 'command', target: name }, resourceScope, requestId);

    const parsedInput = validateSchema(def.input, req.body, `command:${name}:input`);
    const requestHash = computeRequestHash(name, resourceScope, parsedInput);
    const { created, record } = await this.options.operationStore.createOrGet({
      operationId,
      userId: auth.userId,
      resourceScope,
      operationType: name,
      requestHash,
    });

    if (!created) {
      if (record.status === 'accepted' || record.status === 'running') {
        return this.json(202, requestId, toPublicOperation(record));
      }
      return this.json(record.status === 'failed' ? 200 : 200, requestId, toPublicOperation(record));
    }

    await this.options.operationStore.update(auth.userId, operationId, { status: 'running' });
    const ctx = {
      ...createRequestContext({
        requestId,
        traceId,
        userId: auth.userId,
        operationId,
        signal: req.signal,
      }),
      auth,
      operationId,
    };

    try {
      const outcome = await handler(parsedInput, ctx);
      if (isAsyncAcceptedResult(outcome)) {
        const updated = await this.options.operationStore.update(auth.userId, operationId, {
          status: 'accepted',
          taskId: outcome.taskId,
        });
        return this.json(202, requestId, toPublicOperation(updated));
      }

      const validatedOutput = validateSchema(def.output, outcome, `command:${name}:output`);
      const updated = await this.options.operationStore.update(auth.userId, operationId, {
        status: 'succeeded',
        result: validatedOutput,
      });
      return this.json(200, requestId, toPublicOperation(updated));
    } catch (rawErr) {
      const err = toBusError(rawErr, { requestId, operationId });
      const nextStatus = err.outcome === 'unknown' ? 'unknown' : 'failed';
      await this.options.operationStore.update(auth.userId, operationId, {
        status: nextStatus,
        error: err,
      });
      throw err;
    }
  }

  private async handleGetOperation(
    operationId: string,
    auth: AuthContext,
    requestId: string,
  ): Promise<ServerResponse> {
    const record = await this.options.operationStore.get(auth.userId, operationId);
    if (!record) {
      throw new BusError({ code: 'NOT_FOUND', message: `Operation not found: ${operationId}`, requestId });
    }
    await this.enforceAuth(auth, { kind: 'operation', target: operationId }, record.resourceScope, requestId);
    return this.json(200, requestId, toPublicOperation(record));
  }

  private async handleEventBatch(
    req: ServerRequest,
    auth: AuthContext,
    requestId: string,
  ): Promise<ServerResponse> {
    if (!this.options.eventSource) {
      throw new BusError({ code: 'UNAVAILABLE', message: 'Event source not configured', requestId });
    }
    const scopes = req.query?.scopes ? req.query.scopes.split(',').filter(Boolean) : undefined;
    await this.enforceAuth(auth, { kind: 'events', target: 'event-batch' }, scopes?.join(','), requestId);
    const batch = await this.options.eventSource.readAfter({
      auth,
      after: req.query?.after,
      streamEpoch: req.query?.epoch,
      scopes,
    });
    return this.json(200, requestId, batch);
  }

  private async handleTerminalOutput(
    resourceId: string,
    req: ServerRequest,
    auth: AuthContext,
    requestId: string,
  ): Promise<ServerResponse> {
    if (!this.options.streamSource) {
      throw new BusError({ code: 'UNAVAILABLE', message: 'Stream source not configured', requestId });
    }
    await this.enforceAuth(auth, { kind: 'stream', target: resourceId }, resourceId, requestId);
    const page = await this.options.streamSource.readOutput({
      auth,
      resourceId,
      after: req.query?.cursor,
    });
    return this.json(200, requestId, page);
  }

  private async handleTerminalInput(
    resourceId: string,
    req: ServerRequest,
    auth: AuthContext,
    requestId: string,
  ): Promise<ServerResponse> {
    if (!this.options.streamSource) {
      throw new BusError({ code: 'UNAVAILABLE', message: 'Stream source not configured', requestId });
    }
    await this.enforceAuth(auth, { kind: 'stream', target: resourceId }, resourceId, requestId);
    await this.options.streamSource.sendInput({ auth, resourceId, input: req.body });
    return this.json(202, requestId, { accepted: true });
  }

  private checkProtocolVersion(headers: Record<string, string | undefined>): void {
    const raw = headers['x-appbus-version'];
    if (!raw) return;
    const expected = this.options.contract.protocolVersion ?? APPBUS_PROTOCOL_VERSION;
    if (Number(raw) !== expected) {
      throw new BusError({
        code: 'VERSION_UNSUPPORTED',
        message: `Unsupported AppBus protocol version: ${raw}, expected ${expected}`,
      });
    }
  }

  private async enforceAuth(
    auth: AuthContext,
    action: { kind: 'query' | 'command' | 'operation' | 'events' | 'stream'; target: string },
    resourceScope: string | undefined,
    requestId: string,
  ): Promise<void> {
    const allowed = await this.authorizer.authorize(auth, action, resourceScope);
    if (!allowed) {
      throw new BusError({
        code: 'FORBIDDEN',
        message: `Forbidden: ${action.kind}:${action.target}`,
        requestId,
      });
    }
  }

  private acquireUserQuota(userId: string, requestId: string): void {
    const current = this.inflightByUser.get(userId) ?? 0;
    if (current >= this.maxConcurrentPerUser) {
      throw new BusError({
        code: 'RATE_LIMITED',
        message: 'User concurrent request limit exceeded',
        retryAfterMs: 1000,
        requestId,
      });
    }
    this.inflightByUser.set(userId, current + 1);
  }

  private releaseUserQuota(userId: string): void {
    const current = this.inflightByUser.get(userId) ?? 1;
    if (current <= 1) {
      this.inflightByUser.delete(userId);
    } else {
      this.inflightByUser.set(userId, current - 1);
    }
  }

  private json(status: number, requestId: string, body: unknown): ServerResponse {
    return {
      status,
      headers: {
        'content-type': 'application/json',
        'x-request-id': requestId,
      },
      body,
    };
  }
}

function toPublicOperation(record: {
  operationId: string;
  status: Operation['status'];
  result?: unknown;
  resultRef?: string;
  error?: BusError;
  taskId?: string;
}): Operation {
  const op: Operation = {
    operationId: record.operationId,
    status: record.status,
  };
  if (record.result !== undefined) op.result = record.result;
  if (record.resultRef !== undefined) op.resultRef = record.resultRef;
  if (record.error !== undefined) op.error = record.error;
  if (record.taskId !== undefined) op.taskId = record.taskId;
  return op;
}

function isAsyncAcceptedResult(value: unknown): value is { async: true; taskId?: string } {
  return Boolean(value) && typeof value === 'object' && (value as Record<string, unknown>).async === true;
}

function escapeRegex(str: string): string {
  return str.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}
