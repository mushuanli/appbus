/**
 * Event subscription manager.
 * Combines ConnectionSupervisor (SSE primary + Polling fallback), CursorTracker (applied-only),
 * per-handler fault isolation, and Resync notification dispatch.
 */

import {
  Contract,
  EventEnvelope,
  EventHandler,
  ResyncFrame,
  SubscribeOptions,
  Subscription,
  TopicKey,
  validateSchema,
} from '../core/contracts.js';
import { BusError, toBusError } from '../core/errors.js';
import { createTraceId, createUuidV4 } from '../core/uuid.js';
import { BusLogger, emitLog } from '../diagnostics/logger.js';
import { BusMetrics } from '../diagnostics/metrics.js';
import { CursorTracker } from '../reliability/cursor.js';
import { ConnectionState, ConnectionSupervisor, SupervisorConfig } from '../reliability/supervisor.js';
import { AppBusHttpTransport } from '../transports/http.js';
import { PollingScheduler } from '../transports/polling.js';
import { consumeSseStream, SseFrame } from '../transports/sse.js';

export interface SubscriptionManagerOptions<C extends Contract> {
  contract: C;
  transport: AppBusHttpTransport;
  eventsUrl?: string;
  fetchImpl?: typeof fetch;
  headers?: () => Record<string, string>;
  supervisorConfig?: SupervisorConfig;
  pollingIntervalMs?: number;
  isVisible?: () => boolean;
  logger?: BusLogger;
  metrics?: BusMetrics;
  onStateChange?: (state: ConnectionState, prev: ConnectionState, reason?: string) => void;
}

interface TopicSubscriptionEntry {
  id: string;
  topic: string;
  scopes?: Set<string>;
  handler: (event: EventEnvelope<any>) => void | Promise<void>;
  onResync?: (frame: ResyncFrame) => void | Promise<void>;
  onError?: (err: BusError) => void;
}

export class SubscriptionManager<C extends Contract> {
  private readonly entries = new Map<string, TopicSubscriptionEntry>();
  private readonly cursorTracker = new CursorTracker();
  private readonly supervisor: ConnectionSupervisor;
  private readonly polling: PollingScheduler;
  private started = false;

  constructor(private readonly options: SubscriptionManagerOptions<C>) {
    this.polling = new PollingScheduler({
      intervalMs: options.pollingIntervalMs ?? 10_000,
      isVisible: options.isVisible,
      pollOnce: (signal) => this.pollBatchOnce(signal),
      onError: (err) => {
        emitLog(this.options.logger, 'warn', 'bus.events.poll_error', {
          transport: 'polling',
          reason: toBusError(err).code,
        });
      },
    });

    this.supervisor = new ConnectionSupervisor(
      {
        connect: (gen, signal) => this.connectSse(gen, signal),
        probeHttp: () => this.probeHttp(),
        startPolling: () => {
          this.options.metrics?.incCounter('bus_fallback_total', { transport: 'polling' });
          this.polling.start();
        },
        stopPolling: () => this.polling.stop(),
        onStateChange: (next, prev, reason) => {
          if (next === 'Live') {
            this.options.metrics?.setGauge('bus_connections_active', 1, { plane: 'events' });
          } else if (next === 'Closed' || next === 'Degraded') {
            this.options.metrics?.setGauge('bus_connections_active', 0, { plane: 'events' });
          }
          if (next === 'Backoff') {
            this.options.metrics?.incCounter('bus_reconnect_total', { plane: 'events' });
          }
          emitLog(this.options.logger, 'info', 'bus.events.state', {
            connectionGeneration: this.supervisor.getGeneration(),
            transport: next === 'Polling' ? 'polling' : 'sse',
            reason,
            meta: { prev, next },
          });
          this.options.onStateChange?.(next, prev, reason);
        },
      },
      options.supervisorConfig,
    );
  }

  getState(): ConnectionState {
    return this.supervisor.getState();
  }

  getAppliedCursor(): string | undefined {
    return this.cursorTracker.getAppliedCursor();
  }

  subscribe<K extends TopicKey<C>>(
    topic: K,
    handler: EventHandler<C, K>,
    opt: SubscribeOptions = {},
  ): Subscription {
    if (!this.options.contract.topics[topic]) {
      throw new BusError({
        code: 'INVALID_ARGUMENT',
        message: `Unregistered topic: ${String(topic)}`,
      });
    }

    const id = createUuidV4();
    this.entries.set(id, {
      id,
      topic,
      scopes: opt.scopes ? new Set(opt.scopes) : undefined,
      handler: handler as (event: EventEnvelope<any>) => void | Promise<void>,
      onResync: opt.onResync,
      onError: opt.onError,
    });

    if (opt.after && !this.cursorTracker.getAppliedCursor()) {
      this.cursorTracker.applySnapshotBoundary({
        scope: opt.scopes?.[0] ?? '*',
        revision: 0,
        streamEpoch: this.cursorTracker.getStreamEpoch() ?? '',
        snapshotCursor: opt.after,
      });
    }

    if (!this.started) {
      this.started = true;
      if (opt.syncMode === 'POLLING_FALLBACK' || !this.options.eventsUrl) {
        this.polling.start();
      } else {
        this.supervisor.start();
      }
    }

    return {
      close: () => {
        this.entries.delete(id);
      },
    };
  }

  triggerProbe(): void {
    this.supervisor.triggerProbe();
    if (this.polling.isRunning()) {
      this.polling.triggerImmediate();
    }
  }

  notifyAuthRestored(): void {
    this.supervisor.notifyAuthRestored();
  }

  close(): void {
    this.entries.clear();
    this.polling.stop();
    this.supervisor.close();
  }

  private async connectSse(gen: number, signal: AbortSignal): Promise<void> {
    if (!this.options.eventsUrl) {
      throw new BusError({ code: 'UNAVAILABLE', message: 'SSE endpoint not configured' });
    }
    const url = this.buildSseUrl();
    await consumeSseStream({
      url,
      headers: this.options.headers?.(),
      signal,
      fetchImpl: this.options.fetchImpl,
      onOpen: () => {
        this.supervisor.markCatchingUp(gen);
        this.supervisor.markLive(gen);
      },
      onHeartbeat: () => {
        this.supervisor.recordActivity(gen);
      },
      onFrame: async (frame) => {
        if (!this.supervisor.isCurrentGeneration(gen)) return;
        this.supervisor.recordActivity(gen);
        await this.handleSseFrame(frame);
      },
    });
    if (this.supervisor.isCurrentGeneration(gen)) {
      this.supervisor.reportDisconnect(
        gen,
        new BusError({ code: 'CONNECTION_LOST', message: 'SSE stream ended unexpectedly' }),
      );
    }
  }

  private async handleSseFrame(frame: SseFrame): Promise<void> {
    let parsed: unknown;
    try {
      parsed = JSON.parse(frame.data);
    } catch {
      return;
    }

    if (frame.event === 'resync' || isResyncFrame(parsed)) {
      await this.dispatchResync(parsed as ResyncFrame);
      return;
    }

    if (isEventEnvelope(parsed)) {
      await this.dispatchEvent(parsed);
    }
  }

  private async pollBatchOnce(signal: AbortSignal): Promise<void> {
    const batch = await this.options.transport.pollEvents(
      {
        after: this.cursorTracker.getAppliedCursor(),
        streamEpoch: this.cursorTracker.getStreamEpoch(),
        scopes: this.collectActiveScopes(),
        waitMs: 0,
      },
      {
        requestId: createUuidV4(),
        traceId: createTraceId(),
        signal,
      },
    );

    if (batch.resync) {
      await this.dispatchResync(batch.resync);
      return;
    }

    for (const ev of batch.events) {
      if (signal.aborted) return;
      await this.dispatchEvent(ev);
    }
  }

  private async dispatchEvent(event: EventEnvelope): Promise<void> {
    if (this.cursorTracker.isDuplicate(event.eventId)) return;
    if (this.cursorTracker.hasEpochChanged(event.streamEpoch)) {
      await this.dispatchResync({
        type: 'resync',
        reason: 'epoch_changed',
        scopes: [event.scope],
        streamEpoch: event.streamEpoch,
      });
      return;
    }

    const topicDef = this.options.contract.topics[event.type];
    let validatedPayload = event.payload;
    if (topicDef) {
      validatedPayload = validateSchema(topicDef.payload, event.payload, `topic:${event.type}`);
    }
    const typedEvent: EventEnvelope = { ...event, payload: validatedPayload };

    let handlerError: BusError | undefined;
    for (const entry of this.entries.values()) {
      if (entry.topic !== event.type) continue;
      if (entry.scopes && entry.scopes.size > 0 && !entry.scopes.has(event.scope)) continue;
      try {
        await entry.handler(typedEvent);
      } catch (err) {
        const busErr = handlerError ??= toBusError(err);
        entry.onError?.(busErr);
        emitLog(this.options.logger, 'error', 'bus.events.handler_error', {
          scope: event.scope,
          reason: busErr.code,
          meta: { topic: event.type, eventId: event.eventId },
        });
      }
    }

    if (handlerError) throw handlerError;
    this.cursorTracker.markApplied({
      eventId: event.eventId, cursor: event.cursor, streamEpoch: event.streamEpoch,
      scope: event.scope, revision: event.revision,
    });
  }

  private async dispatchResync(frame: ResyncFrame): Promise<void> {
    this.options.metrics?.incCounter('bus_resync_total', { reason: frame.reason });
    for (const entry of this.entries.values()) {
      if (!entry.onResync) continue;
      if (entry.scopes && !frame.scopes.includes('*') && !frame.scopes.some(scope => entry.scopes!.has(scope))) continue;
      try {
        await entry.onResync(frame);
      } catch (err) {
        const error = toBusError(err);
        entry.onError?.(error);
        throw error;
      }
    }
    if (frame.snapshotCursor !== undefined && frame.streamEpoch) {
      this.cursorTracker.applySnapshotBoundary({
        scope: '*', revision: 0, snapshotCursor: frame.snapshotCursor, streamEpoch: frame.streamEpoch,
      });
    }
  }

  private buildSseUrl(): string {
    const base = this.options.eventsUrl!;
    const sep = base.includes('?') ? '&' : '?';
    const qs = new URLSearchParams();
    const after = this.cursorTracker.getAppliedCursor();
    if (after) qs.set('after', after);
    const epoch = this.cursorTracker.getStreamEpoch();
    if (epoch) qs.set('epoch', epoch);
    const scopes = this.collectActiveScopes();
    if (scopes && scopes.length > 0) qs.set('scopes', scopes.join(','));
    const q = qs.toString();
    return q ? `${base}${sep}${q}` : base;
  }

  private collectActiveScopes(): string[] | undefined {
    const all = new Set<string>();
    for (const entry of this.entries.values()) {
      if (!entry.scopes || entry.scopes.size === 0) return undefined;
      for (const s of entry.scopes) all.add(s);
    }
    return all.size > 0 ? Array.from(all) : undefined;
  }

  private async probeHttp(): Promise<boolean> {
    if (this.options.transport.probeHealth) {
      return this.options.transport.probeHealth();
    }
    return true;
  }
}

function isResyncFrame(value: unknown): value is ResyncFrame {
  return (
    Boolean(value) &&
    typeof value === 'object' &&
    (value as Record<string, unknown>).type === 'resync'
  );
}

function isEventEnvelope(value: unknown): value is EventEnvelope {
  if (!value || typeof value !== 'object') return false;
  const v = value as Record<string, unknown>;
  return (
    typeof v.eventId === 'string' &&
    typeof v.cursor === 'string' &&
    typeof v.streamEpoch === 'string' &&
    typeof v.type === 'string' &&
    typeof v.scope === 'string'
  );
}
