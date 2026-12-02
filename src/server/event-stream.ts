/**
 * Server-side SSE Event Stream with per-subscriber bounded priority/coalescing queue,
 * replay-to-live handoff without gaps, heartbeat comments, and write(false)/drain backpressure.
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
    if (this.closed) return;

    // Register live subscription BEFORE reading replay journal so no events are lost in handoff.
    const liveBuffer: EventEnvelope[] = [];
    let replaying = true;

    this.unsubscribeLive = this.options.eventSource.subscribeLive(
      { auth: this.options.auth, scopes: this.options.scopes },
      (ev) => {
        if (this.closed) return;
        if (replaying) {
          liveBuffer.push(ev);
        } else {
          this.enqueueEvent(ev);
        }
      },
    );

    const replay = await this.options.eventSource.readAfter({
      auth: this.options.auth,
      after: this.options.after,
      scopes: this.options.scopes,
    });

    if (this.closed) return;

    if (replay.resync) {
      this.queue.enqueueControl(replay.resync);
    } else {
      for (const ev of replay.events) {
        this.seenIds.add(ev.eventId);
        this.enqueueEvent(ev);
      }
    }

    replaying = false;
    for (const ev of liveBuffer) {
      if (!this.seenIds.has(ev.eventId)) {
        this.seenIds.add(ev.eventId);
        this.enqueueEvent(ev);
      }
    }
    this.seenIds.clear();

    this.heartbeatTimer = setInterval(() => {
      if (!this.closed && !this.waitingForDrain) {
        this.writeWithBackpressure(': heartbeat\n\n');
      }
    }, this.heartbeatIntervalMs);

    this.flush();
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
    this.options.sink.end();
  }

  private enqueueEvent(event: EventEnvelope): void {
    const res = this.queue.enqueueEvent(event, event.reliability);
    this.options.metrics?.setGauge('bus_queue_bytes', this.queue.bytes, { plane: 'events' });
    if (res.overflowed) {
      // Queue overflow: clear stale non-control frames and emit resync; if sink is stalled, close stream.
      this.queue.clear();
      const frame: ResyncFrame = {
        type: 'resync',
        reason: 'notification_overflow',
        scopes: this.options.scopes ?? ['*'],
        streamEpoch: this.options.eventSource.getStreamEpoch(),
      };
      this.queue.enqueueControl(frame);
      if (this.waitingForDrain) {
        this.close();
        return;
      }
    }
    this.flush();
  }

  private flush(): void {
    if (this.closed || this.waitingForDrain) return;

    while (!this.closed) {
      const next = this.queue.dequeue();
      if (!next) break;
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
