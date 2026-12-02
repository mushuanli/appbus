/**
 * Fetch-streaming SSE parser and transport adapter.
 * Handles chunked UTF-8 boundaries, CRLF/CR/LF, multi-line data, comment heartbeats, id/event/retry,
 * and bounded frame sizes without relying on native EventSource.
 */

import { BusError, httpStatusToBusErrorCode } from '../core/errors.js';

export interface SseFrame {
  id?: string;
  event: string;
  data: string;
  retry?: number;
}

export interface SseParserCallbacks {
  onFrame(frame: SseFrame): void;
  onComment?(comment: string): void;
}

export interface SseParserOptions {
  maxFrameBytes?: number;
}

const DEFAULT_MAX_FRAME_BYTES = 2 * 1024 * 1024; // 2 MiB

export class SseParser {
  private readonly decoder = new TextDecoder('utf-8');
  private readonly maxFrameBytes: number;
  private lineBuffer = '';
  private dataLines: string[] = [];
  private eventType = 'message';
  private eventId: string | undefined;
  private retryMs: number | undefined;
  private currentFrameBytes = 0;
  private pendingCr = false;

  constructor(
    private readonly callbacks: SseParserCallbacks,
    options: SseParserOptions = {},
  ) {
    this.maxFrameBytes = options.maxFrameBytes ?? DEFAULT_MAX_FRAME_BYTES;
  }

  feed(chunk: Uint8Array): void {
    const text = this.decoder.decode(chunk, { stream: true });
    this.feedText(text);
  }

  flush(): void {
    const tail = this.decoder.decode();
    if (tail.length > 0) {
      this.feedText(tail);
    }
    if (this.lineBuffer.length > 0) {
      this.processLine(this.lineBuffer);
      this.lineBuffer = '';
    }
    this.dispatchFrame();
  }

  private feedText(text: string): void {
    let start = 0;
    for (let i = 0; i < text.length; i++) {
      const ch = text.charCodeAt(i);
      if (this.pendingCr) {
        this.pendingCr = false;
        if (ch === 10) {
          start = i + 1;
          continue;
        }
      }
      if (ch === 10 || ch === 13) {
        this.lineBuffer += text.slice(start, i);
        this.processLine(this.lineBuffer);
        this.lineBuffer = '';
        if (ch === 13) {
          this.pendingCr = true;
        }
        start = i + 1;
      }
    }
    if (start < text.length) {
      this.lineBuffer += text.slice(start);
      this.currentFrameBytes += text.length - start;
      this.assertFrameSize();
    }
  }

  private processLine(line: string): void {
    if (line === '') {
      this.dispatchFrame();
      return;
    }
    if (line.startsWith(':')) {
      this.callbacks.onComment?.(line.slice(1).trim());
      return;
    }

    const colonIdx = line.indexOf(':');
    const field = colonIdx === -1 ? line : line.slice(0, colonIdx);
    let value = colonIdx === -1 ? '' : line.slice(colonIdx + 1);
    if (value.startsWith(' ')) {
      value = value.slice(1);
    }

    if (field === 'data') {
      this.dataLines.push(value);
      this.currentFrameBytes += value.length + 1;
      this.assertFrameSize();
    } else if (field === 'event') {
      this.eventType = value || 'message';
    } else if (field === 'id' && !value.includes('\0')) {
      this.eventId = value;
    } else if (field === 'retry' && /^\d+$/.test(value)) {
      this.retryMs = Number(value);
    }
  }

  private dispatchFrame(): void {
    if (this.dataLines.length === 0) {
      this.resetFrameState();
      return;
    }
    const frame: SseFrame = {
      id: this.eventId,
      event: this.eventType,
      data: this.dataLines.join('\n'),
      retry: this.retryMs,
    };
    this.resetFrameState();
    this.callbacks.onFrame(frame);
  }

  private resetFrameState(): void {
    this.dataLines = [];
    this.eventType = 'message';
    this.retryMs = undefined;
    this.currentFrameBytes = 0;
  }

  private assertFrameSize(): void {
    if (this.currentFrameBytes > this.maxFrameBytes) {
      throw new BusError({
        code: 'BACKPRESSURE_OVERFLOW',
        message: `SSE frame exceeded max size of ${this.maxFrameBytes} bytes`,
      });
    }
  }
}

export interface SseConnectOptions {
  url: string;
  headers?: Record<string, string>;
  signal: AbortSignal;
  fetchImpl?: typeof fetch;
  maxFrameBytes?: number;
  onOpen?(): void;
  onFrame(frame: SseFrame): void | Promise<void>;
  onHeartbeat?(comment: string): void;
}

export async function consumeSseStream(options: SseConnectOptions): Promise<void> {
  const fetchImpl = options.fetchImpl ?? globalThis.fetch.bind(globalThis);
  const response = await fetchImpl(options.url, {
    method: 'GET',
    headers: {
      accept: 'text/event-stream',
      'cache-control': 'no-cache',
      ...(options.headers ?? {}),
    },
    signal: options.signal,
  });

  if (!response.ok) {
    throw new BusError({
      code: httpStatusToBusErrorCode(response.status),
      message: `SSE handshake failed with HTTP ${response.status}`,
      httpStatus: response.status,
    });
  }

  if (!response.body) {
    throw new BusError({
      code: 'CONNECTION_LOST',
      message: 'SSE response has no readable body',
    });
  }

  options.onOpen?.();

  const pendingFrames: SseFrame[] = [];
  const parser = new SseParser(
    {
      onFrame: (frame) => pendingFrames.push(frame),
      onComment: (comment) => options.onHeartbeat?.(comment),
    },
    { maxFrameBytes: options.maxFrameBytes },
  );

  const reader = response.body.getReader();
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      if (value) {
        parser.feed(value);
        while (pendingFrames.length > 0) {
          const next = pendingFrames.shift()!;
          await options.onFrame(next);
        }
      }
    }
    parser.flush();
    while (pendingFrames.length > 0) {
      const next = pendingFrames.shift()!;
      await options.onFrame(next);
    }
  } finally {
    reader.releaseLock();
  }
}
