/**
 * Optional WebSocket bidirectional stream adapter (post-V0.1 / high-throughput terminal).
 * Uses the same generation + byte offset resume contract and bounded outbound buffer.
 */

import { BusError } from '../core/errors.js';

export interface WebSocketLike {
  readonly readyState: number;
  readonly bufferedAmount: number;
  send(data: string | ArrayBufferLike | Blob | ArrayBufferView): void;
  close(code?: number, reason?: string): void;
  addEventListener(type: string, listener: (event: any) => void): void;
  removeEventListener(type: string, listener: (event: any) => void): void;
}

export interface WebSocketStreamAdapterOptions {
  url: string;
  createSocket?: (url: string) => WebSocketLike;
  maxBufferedBytes?: number;
  maxFrameBytes?: number;
}

export class WebSocketStreamAdapter {
  private socket: WebSocketLike | null = null;
  private readonly maxBufferedBytes: number;
  private readonly maxFrameBytes: number;

  constructor(private readonly options: WebSocketStreamAdapterOptions) {
    this.maxBufferedBytes = options.maxBufferedBytes ?? 256 * 1024;
    this.maxFrameBytes = options.maxFrameBytes ?? 64 * 1024;
  }

  connect(handlers: {
    onOpen?: () => void;
    onMessage: (data: string | Uint8Array) => void;
    onClose?: (code: number, reason: string) => void;
    onError?: (err: BusError) => void;
  }): void {
    const factory =
      this.options.createSocket ??
      ((url: string) => {
        const WsCtor = (globalThis as unknown as { WebSocket?: new (u: string) => WebSocketLike }).WebSocket;
        if (!WsCtor) {
          throw new BusError({ code: 'UNAVAILABLE', message: 'WebSocket is not available in this runtime' });
        }
        return new WsCtor(url);
      });

    const ws = factory(this.options.url);
    this.socket = ws;

    ws.addEventListener('open', () => handlers.onOpen?.());
    ws.addEventListener('message', (ev: { data: unknown }) => {
      if (typeof ev.data === 'string') {
        if (ev.data.length > this.maxFrameBytes) {
          handlers.onError?.(
            new BusError({ code: 'BACKPRESSURE_OVERFLOW', message: 'WebSocket frame exceeded maxFrameBytes' }),
          );
          ws.close(1009, 'Frame too large');
          return;
        }
        handlers.onMessage(ev.data);
      } else if (ev.data instanceof ArrayBuffer) {
        if (ev.data.byteLength > this.maxFrameBytes) {
          handlers.onError?.(
            new BusError({ code: 'BACKPRESSURE_OVERFLOW', message: 'WebSocket binary frame too large' }),
          );
          ws.close(1009, 'Frame too large');
          return;
        }
        handlers.onMessage(new Uint8Array(ev.data));
      }
    });
    ws.addEventListener('close', (ev: { code?: number; reason?: string }) => {
      handlers.onClose?.(ev.code ?? 1006, ev.reason ?? '');
    });
    ws.addEventListener('error', () => {
      handlers.onError?.(new BusError({ code: 'CONNECTION_LOST', message: 'WebSocket transport error' }));
    });
  }

  send(payload: string | Uint8Array): void {
    if (!this.socket || this.socket.readyState !== 1) {
      throw new BusError({ code: 'CONNECTION_LOST', message: 'WebSocket is not open' });
    }
    if (this.socket.bufferedAmount > this.maxBufferedBytes) {
      throw new BusError({
        code: 'BACKPRESSURE_OVERFLOW',
        message: 'WebSocket outbound buffer limit exceeded',
      });
    }
    this.socket.send(payload);
  }

  close(code = 1000, reason = 'client_close'): void {
    if (this.socket) {
      this.socket.close(code, reason);
      this.socket = null;
    }
  }
}
