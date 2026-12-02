/**
 * Server-side SSE Event Stream with a bounded per-subscriber queue,
 * ordered replay-to-live handoff, heartbeat comments, and write(false)/drain backpressure.
 */

import { Cursor, EventEnvelope, ResyncFrame } from '../core/contracts.js';
import { BusMetrics } from '../diagnostics/metrics.js';
import { BoundedSubscriberQueue } from '../reliability/flow-control.js';
import { AuthContext, EventSourcePort } from './ports.js';

export interface SseWritableSink {
  /** Returns false when downstream buffer is full (Node ServerResponse.write semantics). */
  write(chunk: string): boolean;
  onceDrain?(cb: () => void): void;
  end(): void;
}

export interface EventStreamSessionOptions {
  eventSource: EventSourcePort;
  auth: AuthContext;
  sink: SseWritableSink;
  after?: Cursor;
  streamEpoch?: string;
  scopes?: string[];
  heartbeatIntervalMs?: number;
  maxQueueItems?: number;
  maxQueueBytes?: number;
  drainTimeoutMs?: number;
  metrics?: BusMetrics;
}

export function formatSseData(event: string, data: unknown, id?: string): string {
  let out = '';
  if (id) out += `id: ${id}\n`;
  if (event && event !== 'message') out += `event: ${event}\n`;
  out += `data: ${JSON.stringify(data)}\n\n`;
  return out;
}

export class EventStreamSession {
  private readonly queue: BoundedSubscriberQueue;
  private readonly seenIds = new Set<string>();
  private unsubscribeLive: (() => void) | null = null;
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private drainTimer: ReturnType<typeof setTimeout> | null = null;
  private waitingForDrain = false;
  private resumeReplay?: () => void;
  private replaying = true;
  private closed = false;

  private readonly heartbeatIntervalMs: number;
  private readonly drainTimeoutMs: number;

  constructor(private readonly options: EventStreamSessionOptions) {
    this.heartbeatIntervalMs = options.heartbeatIntervalMs ?? 15_000;
    this.drainTimeoutMs = options.drainTimeoutMs ?? 15_000;
    this.queue = new BoundedSubscriberQueue({
      maxItems: options.maxQueueItems ?? 256,
      maxBytes: options.maxQueueBytes ?? 1024 * 1024,
    });
  }

  async start(): Promise<void> {
    if (this.closed || this.unsubscribeLive) return;
    const source = this.options.eventSource;
    const epoch = source.getStreamEpoch();
    // Register first, then capture the high-water mark in the same turn.
    this.unsubscribeLive = source.subscribeLive(
      { auth: this.options.auth, scopes: this.options.scopes },
      event => event.streamEpoch === epoch ? this.enqueueEvent(event) : this.close(),
    );
    try {
      await this.replay(epoch, source.getReplayBoundary?.());
    } catch (error) {
      this.close();
      throw error;
    }
    if (this.closed) return;
    this.replaying = false;
    this.flush();
    if (this.closed) return;
    this.heartbeatTimer = setInterval(() => {
      if (!this.closed && !this.waitingForDrain) this.writeWithBackpressure(': heartbeat\n\n');
    }, this.heartbeatIntervalMs);
  }

  private async replay(epoch: string, through?: Cursor): Promise<void> {
    const {eventSource, auth, scopes} = this.options;
    let after = this.options.after;
    while (!this.closed) {
      const page = await eventSource.readAfter({
        auth, scopes, after, through, streamEpoch: this.options.streamEpoch ?? epoch,
      });
      if (this.closed) return;
      if (page.resync) {
        this.queue.clear();
        const snapshotCursor = eventSource.getReplayBoundary?.() ?? page.resync.snapshotCursor;
        this.writeWithBackpressure(formatSseData('resync', {...page.resync, snapshotCursor}));
        return;
      }
      for (const event of page.events) {
        if (!await this.writeReplayEvent(event, through)) return;
      }
      if (!page.hasMore) return;
      if (!page.nextCursor || page.nextCursor === after) {
        throw new Error('Event replay cursor did not advance');
      }
      after = page.nextCursor;
    }
  }

  private async writeReplayEvent(event: EventEnvelope, through?: Cursor): Promise<boolean> {
    if (through === undefined) this.seenIds.add(event.eventId);
    if (!this.writeWithBackpressure(formatSseData('message', event, event.cursor)) && this.waitingForDrain && !this.closed) {
      await new Promise<void>(resolve => {this.resumeReplay = resolve;});
    }
    return !this.closed;
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    if (this.drainTimer) {
      clearTimeout(this.drainTimer);
      this.drainTimer = null;
    }
    this.unsubscribeLive?.();
    this.unsubscribeLive = null;
    this.queue.clear();
    this.resumeReplay?.();
    this.resumeReplay = undefined;
    this.options.sink.end();
  }

  private enqueueEvent(event: EventEnvelope): void {
    // A single applied cursor requires FIFO delivery, including when a sink is stalled.
    const res = this.queue.enqueueEvent(event, 'state_change');
    this.options.metrics?.setGauge('bus_queue_bytes', this.queue.bytes, { plane: 'events' });
    if (res.overflowed) {
      if (this.waitingForDrain || this.replaying) {
        this.close();
        return;
      }
      this.queue.clear();
      const source = this.options.eventSource;
      const frame: ResyncFrame = {
        type: 'resync',
        reason: 'notification_overflow',
        scopes: this.options.scopes ?? ['*'],
        streamEpoch: source.getStreamEpoch(),
        snapshotCursor: source.getReplayBoundary?.(),
      };
      this.queue.enqueueControl(frame);
    }
    this.flush();
  }

  private flush(): void {
    if (this.closed || this.waitingForDrain || this.replaying) return;

    while (!this.closed) {
      const next = this.queue.dequeue();
      if (!next) {this.seenIds.clear(); break;}
      if (next.kind === 'event' && this.seenIds.delete(next.event.eventId)) continue;
      const chunk =
        next.kind === 'control'
          ? formatSseData('resync', next.frame)
          : formatSseData('message', next.event, next.event.cursor);

      const ok = this.writeWithBackpressure(chunk);
      if (!ok) {
        break;
      }
    }
    this.options.metrics?.setGauge('bus_queue_bytes', this.queue.bytes, { plane: 'events' });
  }

  private writeWithBackpressure(chunk: string): boolean {
    let ok = true;
    try {
      ok = this.options.sink.write(chunk);
    } catch {
      this.close();
      return false;
    }
    if (!ok) {
      this.waitingForDrain = true;
      if (this.options.sink.onceDrain) {
        this.drainTimer = setTimeout(() => {
          if (this.waitingForDrain) {
            this.close();
          }
        }, this.drainTimeoutMs);
        this.options.sink.onceDrain(() => {
          if (this.drainTimer) {
            clearTimeout(this.drainTimer);
            this.drainTimer = null;
          }
          this.waitingForDrain = false;
          this.resumeReplay?.();
          this.resumeReplay = undefined;
          this.flush();
        });
      } else {
        // Sink reported backpressure without drain notification; close slow consumer safely.
        this.close();
      }
    }
    return ok;
  }
}
