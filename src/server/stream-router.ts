/**
 * Dedicated terminal/interactive SSE stream server.
 * Isolated from the main Event Hub with per-subscriber pending byte cap and drain backpressure.
 */

import { TerminalGapFrame, TerminalOutputChunk } from '../core/contracts.js';
import { formatSseData, SseWritableSink } from './event-stream.js';
import { AuthContext, StreamSourcePort } from './ports.js';

export interface DedicatedStreamSessionOptions {
  streamSource: StreamSourcePort;
  auth: AuthContext;
  resourceId: string;
  sink: SseWritableSink;
  after?: string;
  maxPendingBytes?: number;
  heartbeatIntervalMs?: number;
  drainTimeoutMs?: number;
}

export class DedicatedStreamSession {
  private readonly pending: Array<{ data: string; bytes: number }> = [];
  private pendingBytes = 0;
  private waitingForDrain = false;
  private closed = false;
  private unsubscribe: (() => void) | null = null;
  private heartbeatTimer: ReturnType<typeof setInterval> | null = null;
  private drainTimer: ReturnType<typeof setTimeout> | null = null;

  private readonly maxPendingBytes: number;
  private readonly heartbeatIntervalMs: number;
  private readonly drainTimeoutMs: number;

  constructor(private readonly options: DedicatedStreamSessionOptions) {
    this.maxPendingBytes = options.maxPendingBytes ?? 256 * 1024; // 256 KiB
    this.heartbeatIntervalMs = options.heartbeatIntervalMs ?? 15_000;
    this.drainTimeoutMs = options.drainTimeoutMs ?? 15_000;
  }

  async start(): Promise<void> {
    if (this.closed) return;

    const liveBuffer: Array<TerminalOutputChunk | TerminalGapFrame> = [];
    let catchingUp = true;

    this.unsubscribe = this.options.streamSource.subscribeOutput(
      { auth: this.options.auth, resourceId: this.options.resourceId },
      (frame) => {
        if (this.closed) return;
        if (catchingUp) {
          liveBuffer.push(frame);
        } else {
          this.enqueueFrame(frame);
        }
      },
    );

    const page = await this.options.streamSource.readOutput({
      auth: this.options.auth,
      resourceId: this.options.resourceId,
      after: this.options.after,
    });

    if (this.closed) return;

    let lastOffset = page.nextOffset ? BigInt(page.nextOffset) : 0n;
    if (page.gap) {
      this.enqueueFrame(page.gap);
    }
    for (const chunk of page.chunks) {
      this.enqueueFrame(chunk);
    }

    catchingUp = false;
    for (const frame of liveBuffer) {
      if ('type' in frame && frame.type === 'terminal.reset') {
        lastOffset = BigInt(frame.nextOffset);
        this.enqueueFrame(frame);
      } else if ('offset' in frame && BigInt(frame.nextOffset) > lastOffset) {
        lastOffset = BigInt(frame.nextOffset);
        this.enqueueFrame(frame);
      }
    }

    this.heartbeatTimer = setInterval(() => {
      if (!this.closed && !this.waitingForDrain) {
        this.writeChunk(': heartbeat\n\n');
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
    this.unsubscribe?.();
    this.unsubscribe = null;
    this.pending.length = 0;
    this.pendingBytes = 0;
    this.options.sink.end();
  }

  private enqueueFrame(frame: TerminalOutputChunk | TerminalGapFrame): void {
    const id = 'nextOffset' in frame ? frame.nextOffset : undefined;
    const eventName = 'type' in frame ? 'reset' : 'output';
    const serialized = formatSseData(eventName, frame, id);
    const bytes = serialized.length;

    if (this.pendingBytes + bytes > this.maxPendingBytes) {
      // Slow terminal consumer exceeded pending byte cap: disconnect only this stream.
      this.close();
      return;
    }

    this.pending.push({ data: serialized, bytes });
    this.pendingBytes += bytes;
    this.flush();
  }

  private flush(): void {
    if (this.closed || this.waitingForDrain) return;
    while (!this.closed && this.pending.length > 0) {
      const next = this.pending.shift()!;
      this.pendingBytes = Math.max(0, this.pendingBytes - next.bytes);
      if (!this.writeChunk(next.data)) {
        break;
      }
    }
  }

  private writeChunk(chunk: string): boolean {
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
          if (this.waitingForDrain) this.close();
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
        this.close();
      }
    }
    return ok;
  }
}
