/**
 * Main AppBus client factory.
 */

import {
  APPBUS_PROTOCOL_VERSION,
  AppBus,
  AppStream,
  BusCapabilities,
  CallOptions,
  CommandInput,
  CommandKey,
  CommandOptions,
  CommandOutput,
  Contract,
  EventHandler,
  QueryInput,
  QueryKey,
  QueryOutput,
  StreamInput,
  StreamKey,
  StreamOptions,
  StreamOutput,
  SubscribeOptions,
  Subscription,
  TopicKey,
} from '../core/contracts.js';
import { createRequestContext } from '../core/context.js';
import { BusError } from '../core/errors.js';
import { RetryPolicy } from '../core/policy.js';
import { BusLogger } from '../diagnostics/logger.js';
import { BusMetrics } from '../diagnostics/metrics.js';
import { RetryBudget } from '../reliability/retry.js';
import { ConnectionState, SupervisorConfig } from '../reliability/supervisor.js';
import { AppBusHttpTransport, FetchHttpTransport } from '../transports/http.js';
import { executeCommand } from './command.js';
import { executeQuery } from './request.js';
import { DedicatedAppStream } from './stream.js';
import { SubscriptionManager } from './subscription.js';

export interface AppBusClientOptions<C extends Contract> {
  contract: C;
  baseUrl?: string;
  apiPrefix?: string;
  transport?: AppBusHttpTransport;
  fetchImpl?: typeof fetch;
  defaultHeaders?: Record<string, string> | (() => Record<string, string>);
  durableIdempotencyReady?: boolean;
  reconcileUnknownOutcome?: boolean;
  retryPolicy?: Partial<RetryPolicy>;
  retryBudget?: RetryBudget;
  supervisorConfig?: SupervisorConfig;
  pollingIntervalMs?: number;
  isVisible?: () => boolean;
  logger?: BusLogger;
  metrics?: BusMetrics;
  onEventStateChange?: (state: ConnectionState, prev: ConnectionState, reason?: string) => void;
  now?: () => number;
  sleep?: (ms: number, signal?: AbortSignal) => Promise<void>;
  random?: () => number;
}

export function createAppBusClient<C extends Contract>(
  options: AppBusClientOptions<C>,
): AppBus<C> & {
  getEventConnectionState(): ConnectionState;
  triggerProbe(): void;
  notifyAuthRestored(): void;
} {
  const apiPrefix = (options.apiPrefix ?? '/api/v1').replace(/\/+$/, '');
  const baseUrl = options.baseUrl?.replace(/\/+$/, '');
  const transport =
    options.transport ??
    (baseUrl
      ? new FetchHttpTransport({
          baseUrl,
          apiPrefix,
          fetchImpl: options.fetchImpl,
          defaultHeaders: options.defaultHeaders,
        })
      : undefined);

  if (!transport) {
    throw new BusError({
      code: 'INVALID_ARGUMENT',
      message: 'createAppBusClient requires either baseUrl or transport',
    });
  }

  let durableReady = options.durableIdempotencyReady ?? true;
  const retryBudget = options.retryBudget ?? new RetryBudget();
  const resolveHeaders = () =>
    typeof options.defaultHeaders === 'function'
      ? options.defaultHeaders()
      : { ...(options.defaultHeaders ?? {}) };

  const subscriptions = new SubscriptionManager<C>({
    contract: options.contract,
    transport,
    eventsUrl: baseUrl ? `${baseUrl}${apiPrefix}/bus/events` : undefined,
    fetchImpl: options.fetchImpl,
    headers: resolveHeaders,
    supervisorConfig: options.supervisorConfig,
    pollingIntervalMs: options.pollingIntervalMs,
    isVisible: options.isVisible,
    logger: options.logger,
    metrics: options.metrics,
    onStateChange: options.onEventStateChange,
  });

  const activeStreams = new Set<DedicatedAppStream<any, any>>();

  return {
    async capabilities(opt: CallOptions = {}): Promise<BusCapabilities> {
      const ctx = createRequestContext({
        traceId: opt.traceId,
        deadlineMs: opt.deadlineMs ?? 5000,
        signal: opt.signal,
        now: options.now,
      });
      const caps = await transport.capabilities({
        requestId: ctx.requestId,
        traceId: ctx.traceId,
        signal: ctx.signal,
        timeoutMs: opt.deadlineMs ?? 5000,
      });
      if (caps.protocolVersion !== (options.contract.protocolVersion ?? APPBUS_PROTOCOL_VERSION)) {
        throw new BusError({
          code: 'VERSION_UNSUPPORTED',
          message: `Incompatible AppBus protocol version: server=${caps.protocolVersion}`,
        });
      }
      durableReady = caps.durableIdempotency;
      return caps;
    },

    request<K extends QueryKey<C>>(
      key: K,
      input: QueryInput<C, K>,
      opt?: CallOptions,
    ): Promise<QueryOutput<C, K>> {
      return executeQuery(
        {
          contract: options.contract,
          transport,
          retryPolicy: options.retryPolicy,
          retryBudget,
          logger: options.logger,
          metrics: options.metrics,
          now: options.now,
          sleep: options.sleep,
          random: options.random,
        },
        key,
        input,
        opt,
      );
    },

    command<K extends CommandKey<C>>(
      key: K,
      input: CommandInput<C, K>,
      opt: CommandOptions,
    ): Promise<import('../core/contracts.js').Operation<CommandOutput<C, K>>> {
      return executeCommand(
        {
          contract: options.contract,
          transport,
          durableIdempotencyReady: () => durableReady,
          reconcileUnknownOutcome: options.reconcileUnknownOutcome,
          retryPolicy: options.retryPolicy,
          retryBudget,
          logger: options.logger,
          metrics: options.metrics,
          now: options.now,
          sleep: options.sleep,
          random: options.random,
        },
        key,
        input,
        opt,
      );
    },

    getOperation<T = unknown>(operationId: string, opt: CallOptions = {}) {
      const ctx = createRequestContext({
        traceId: opt.traceId,
        operationId,
        deadlineMs: opt.deadlineMs ?? 5000,
        signal: opt.signal,
        now: options.now,
      });
      return transport.getOperation<T>(operationId, {
        requestId: ctx.requestId,
        traceId: ctx.traceId,
        operationId,
        signal: ctx.signal,
        timeoutMs: opt.deadlineMs ?? 5000,
      });
    },

    subscribe<K extends TopicKey<C>>(
      topic: K,
      handler: EventHandler<C, K>,
      opt?: SubscribeOptions,
    ): Subscription {
      return subscriptions.subscribe(topic, handler, opt);
    },

    stream<K extends StreamKey<C>>(
      key: K,
      opt: StreamOptions,
    ): AppStream<StreamInput<C, K>, StreamOutput<C, K>> {
      if (!options.contract.streams[key]) {
        throw new BusError({
          code: 'INVALID_ARGUMENT',
          message: `Unregistered stream key: ${String(key)}`,
        });
      }
      const streamUrl = baseUrl
        ? `${baseUrl}${apiPrefix}/terminals/${encodeURIComponent(opt.resourceId)}/stream`
        : undefined;
      const stream = new DedicatedAppStream<StreamInput<C, K>, StreamOutput<C, K>>({
        streamUrl,
        transport,
        resourceId: opt.resourceId,
        after: opt.after,
        fetchImpl: options.fetchImpl,
        headers: resolveHeaders,
        supervisorConfig: options.supervisorConfig,
        metrics: options.metrics,
        onGap: opt.onGap,
        onStateChange: opt.onStateChange,
      });
      activeStreams.add(stream);
      return stream;
    },

    getEventConnectionState(): ConnectionState {
      return subscriptions.getState();
    },

    triggerProbe(): void {
      subscriptions.triggerProbe();
    },

    notifyAuthRestored(): void {
      subscriptions.notifyAuthRestored();
    },

    async close(): Promise<void> {
      subscriptions.close();
      await Promise.all(Array.from(activeStreams).map((s) => s.close()));
      activeStreams.clear();
    },
  };
}
