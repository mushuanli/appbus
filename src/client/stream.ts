/**
 * Dedicated interactive/terminal stream client (AppStream).
 * Isolated from the main event bus: own ConnectionSupervisor, byte-offset cursor resume,
 * generation change detection, explicit gap reporting, and non-replaying input acceptance semantics.
 */

import {
  AppStream,
  StreamOptions,
  TerminalGapFrame,
  TerminalOutputChunk,
} from '../core/contracts.js';
import { BusError } from '../core/errors.js';
import { createTraceId, createUuidV4 } from '../core/uuid.js';
import { BusMetrics } from '../diagnostics/metrics.js';
import { ConnectionSupervisor, SupervisorConfig } from '../reliability/supervisor.js';
import { AppBusHttpTransport } from '../transports/http.js';
import { consumeSseStream } from '../transports/sse.js';

export interface DedicatedStreamClientOptions {
  streamUrl?: string;
  transport: AppBusHttpTransport;
  resourceId: string;
  after?: string;
  fetchImpl?: typeof fetch;
  headers?: () => Record<string, string>;
  supervisorConfig?: SupervisorConfig;
  metrics?: BusMetrics;
  onGap?: (gap: TerminalGapFrame) => void;
  onStateChange?: (state: string) => void;
}

class AsyncOutputQueue<T> implements AsyncIterable<T> {
  private readonly buffer: T[] = [];
  private readonly waiters: Array<(res: IteratorResult<T>) => void> = [];
  private closed = false;

  push(item: T): void {
    if (this.closed) return;
    const waiter = this.waiters.shift();
    if (waiter) {
      waiter({ value: item, done: false });
    } else {
      this.buffer.push(item);
    }
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    while (this.waiters.length > 0) {
      const waiter = this.waiters.shift()!;
      waiter({ value: undefined as unknown as T, done: true });
    }
  }

  [Symbol.asyncIterator](): AsyncIterator<T> {
    return {
      next: () => {
        if (this.buffer.length > 0) {
          return Promise.resolve({ value: this.buffer.shift()!, done: false });
        }
        if (this.closed) {
          return Promise.resolve({ value: undefined as unknown as T, done: true });
        }
        return new Promise((resolve) => {
          this.waiters.push(resolve);
        });
      },
    };
  }
}

export class DedicatedAppStream<In, Out = TerminalOutputChunk> implements AppStream<In, Out> {
  private readonly queue = new AsyncOutputQueue<Out>();
  private readonly supervisor: ConnectionSupervisor;
  private offset: string | undefined;
  private generation: string | undefined;
  private closed = false;

  constructor(private readonly options: DedicatedStreamClientOptions) {
    this.offset = options.after;
    this.supervisor = new ConnectionSupervisor(
      {
        connect: (gen, signal) => this.connectStream(gen, signal),
        onStateChange: (next) => {
          options.onStateChange?.(next);
        },
      },
      options.supervisorConfig,
    );

    if (options.streamUrl) {
      this.supervisor.start();
    } else {
      void this.pullCatchupPage();
    }
  }

  get output(): AsyncIterable<Out> {
    return this.queue;
  }

  getOffset(): string | undefined {
    return this.offset;
  }

  getGeneration(): string | undefined {
    return this.generation;
  }

  /**
   * Sends input to the terminal/stream. Never auto-replays on reconnect to avoid duplicate commands.
   */
  async send(input: In): Promise<void> {
    if (this.closed) {
      throw new BusError({ code: 'ABORTED', message: 'Stream is closed' });
    }
    const state = this.supervisor.getState();
    if (this.options.streamUrl && (state === 'Degraded' || state === 'Backoff' || state === 'AuthRequired')) {
      throw new BusError({
        code: 'CONNECTION_LOST',
        message: 'Stream disconnected; input paused and not auto-replayed',
        retryable: false,
      });
    }
    await this.options.transport.sendStreamInput(this.options.resourceId, input, {
      requestId: createUuidV4(),
      traceId: createTraceId(),
    });
  }

  /** Detaches local stream observer without killing the remote PTY/session. */
  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.supervisor.close();
    this.queue.close();
  }

  private async connectStream(gen: number, signal: AbortSignal): Promise<void> {
    const base = this.options.streamUrl!;
    const sep = base.includes('?') ? '&' : '?';
    const url = this.offset ? `${base}${sep}after=${encodeURIComponent(this.offset)}` : base;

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
      onFrame: (frame) => {
        if (!this.supervisor.isCurrentGeneration(gen)) return;
        this.supervisor.recordActivity(gen);
        this.handleParsedPayload(frame.data);
      },
    });

    if (this.supervisor.isCurrentGeneration(gen)) {
      this.supervisor.reportDisconnect(
        gen,
        new BusError({ code: 'CONNECTION_LOST', message: 'Dedicated stream closed' }),
      );
    }
  }

  private async pullCatchupPage(): Promise<void> {
    const page = await this.options.transport.readStreamOutput(
      this.options.resourceId,
      this.offset,
      { requestId: createUuidV4(), traceId: createTraceId() },
    );
    if (page.gap) {
      this.handleGap(page.gap);
    }
    for (const chunk of page.chunks) {
      this.acceptChunk(chunk);
    }
  }

  private handleParsedPayload(raw: string): void {
    let parsed: unknown;
    try {
      parsed = JSON.parse(raw);
    } catch {
      return;
    }
    if (!parsed || typeof parsed !== 'object') return;
    const obj = parsed as Record<string, unknown>;
    if (obj.type === 'terminal.reset') {
      this.handleGap(obj as unknown as TerminalGapFrame);
      return;
    }
    if (typeof obj.nextOffset === 'string' && typeof obj.generation === 'string') {
      this.acceptChunk(obj as unknown as TerminalOutputChunk);
    }
  }

  private acceptChunk(chunk: TerminalOutputChunk): void {
    if (this.generation && this.generation !== chunk.generation) {
      this.handleGap({
        type: 'terminal.reset',
        terminalId: chunk.terminalId,
        generation: chunk.generation,
        reason: 'generation_changed',
        nextOffset: chunk.offset,
      });
    }
    this.generation = chunk.generation;
    this.offset = chunk.nextOffset;
    this.queue.push(chunk as unknown as Out);
  }

  private handleGap(gap: TerminalGapFrame): void {
    this.generation = gap.generation;
    this.offset = gap.nextOffset;
    this.options.metrics?.incCounter('bus_terminal_gap_total', { reason: gap.reason });
    this.options.onGap?.(gap);
  }
}

export function createDedicatedStream<In, Out>(
  options: DedicatedStreamClientOptions,
  _streamOpt?: StreamOptions,
): DedicatedAppStream<In, Out> {
  return new DedicatedAppStream<In, Out>(options);
}
