import { describe, expect, it } from 'vitest';
import {
  BoundedSubscriberQueue,
  ByteRingBuffer,
  ConnectionSupervisor,
  SseFrame,
  SseParser,
} from '../../src/index.js';
import { BusError } from '../../src/core/errors.js';

describe('SseParser', () => {
  it('parses chunked UTF-8, CRLF, multi-line data, comment heartbeats, and id/event/retry', () => {
    const frames: SseFrame[] = [];
    const comments: string[] = [];
    const parser = new SseParser({
      onFrame: (f) => frames.push(f),
      onComment: (c) => comments.push(c),
    });

    const raw = ': heartbeat\r\nid: 42\r\nevent: update\r\nretry: 3000\r\ndata: 你好\r\ndata: 世界\r\n\r\n';
    const bytes = new TextEncoder().encode(raw);

    // Split in the middle of multi-byte UTF-8 characters.
    for (let i = 0; i < bytes.length; i += 2) {
      parser.feed(bytes.subarray(i, i + 2));
    }
    parser.flush();

    expect(comments).toEqual(['heartbeat']);
    expect(frames).toEqual([
      {
        id: '42',
        event: 'update',
        retry: 3000,
        data: '你好\n世界',
      },
    ]);
  });

  it('rejects frames exceeding maxFrameBytes', () => {
    const parser = new SseParser({ onFrame: () => {} }, { maxFrameBytes: 16 });
    expect(() => parser.feed(new TextEncoder().encode('data: 0123456789abcdef0123456789\n\n'))).toThrow(
      BusError,
    );
  });
});

describe('BoundedSubscriberQueue', () => {
  it('prioritizes Control > Reliable > Coalescing > Telemetry and coalesces invalidations', () => {
    const q = new BoundedSubscriberQueue({ maxItems: 10, maxBytes: 100_000 });
    q.enqueueEvent(
      {
        v: 1,
        eventId: 't1',
        streamEpoch: 'e1',
        cursor: '1',
        type: 'cpu',
        scope: 'sys',
        timestamp: 1,
        reliability: 'telemetry',
        payload: { v: 10 },
      },
      'telemetry',
    );
    q.enqueueEvent(
      {
        v: 1,
        eventId: 'i1',
        streamEpoch: 'e1',
        cursor: '2',
        type: 'rooms.changed',
        scope: 'p1',
        resourceId: 'r1',
        revision: 101,
        timestamp: 2,
        reliability: 'invalidation',
        payload: {},
      },
      'invalidation',
    );
    const coalesced = q.enqueueEvent(
      {
        v: 1,
        eventId: 'i2',
        streamEpoch: 'e1',
        cursor: '3',
        type: 'rooms.changed',
        scope: 'p1',
        resourceId: 'r1',
        revision: 103,
        timestamp: 3,
        reliability: 'invalidation',
        payload: {},
      },
      'invalidation',
    );
    expect(coalesced.coalesced).toBe(true);

    q.enqueueEvent(
      {
        v: 1,
        eventId: 'b1',
        streamEpoch: 'e1',
        cursor: '4',
        type: 'interaction.requested',
        scope: 'p1',
        timestamp: 4,
        reliability: 'business_event',
        payload: {},
      },
      'business_event',
    );
    q.enqueueControl({ type: 'resync', reason: 'sequence_gap', scopes: ['p1'] });

    const f1 = q.dequeue();
    const f2 = q.dequeue();
    const f3 = q.dequeue();
    const f4 = q.dequeue();

    expect(f1?.kind).toBe('control');
    expect(f2?.kind === 'event' && f2.event.eventId).toBe('b1');
    expect(f3?.kind === 'event' && f3.event.revision).toBe(103);
    expect(f4?.kind === 'event' && f4.event.eventId).toBe('t1');
  });
});

describe('ByteRingBuffer', () => {
  it('tracks monotonic offsets and reports gap when old bytes are evicted', () => {
    const ring = new ByteRingBuffer(1024);
    ring.append(new Uint8Array(600).fill(65));
    ring.append(new Uint8Array(600).fill(66));

    expect(ring.headOffset).toBe(1200n);
    expect(ring.baseOffset).toBe(176n);

    const expired = ring.readFrom(0n);
    expect(expired.gap).toBe(true);
    expect(expired.lostBytes).toBe(176);
    expect(expired.nextOffset).toBe(176n);

    const fresh = ring.readFrom(176n, 500);
    expect(fresh.gap).toBe(false);
    expect(fresh.data.byteLength).toBe(500);
    expect(fresh.nextOffset).toBe(676n);
  });
});

describe('ConnectionSupervisor', () => {
  it('transitions to AuthRequired on AUTH_REQUIRED and recovers when auth restored', async () => {
    const states: string[] = [];
    let attempt = 0;
    const sup = new ConnectionSupervisor(
      {
        connect: async (gen) => {
          attempt += 1;
          if (attempt === 1) {
            throw new BusError({ code: 'AUTH_REQUIRED', message: 'cert expired' });
          }
          sup.markCatchingUp(gen);
          sup.markLive(gen);
        },
        onStateChange: (next) => states.push(next),
      },
      { baseBackoffMs: 10, maxBackoffMs: 20 },
    );

    sup.start();
    await new Promise((r) => setTimeout(r, 10));
    expect(sup.getState()).toBe('AuthRequired');

    sup.notifyAuthRestored();
    await new Promise((r) => setTimeout(r, 10));
    expect(sup.getState()).toBe('Live');

    sup.close();
    expect(sup.getState()).toBe('Closed');
    expect(states).toContain('AuthRequired');
    expect(states).toContain('Live');
  });

  it('falls back to Polling after sustained failures when HTTP probe succeeds', async () => {
    let pollingStarted = false;
    const sup = new ConnectionSupervisor(
      {
        connect: async () => {
          throw new BusError({ code: 'CONNECTION_LOST', message: 'sse blocked' });
        },
        probeHttp: async () => true,
        startPolling: () => {
          pollingStarted = true;
        },
        stopPolling: () => {
          pollingStarted = false;
        },
      },
      { baseBackoffMs: 5, maxBackoffMs: 10, failuresBeforePolling: 2, pollingCooldownMs: 5000 },
    );

    sup.start();
    await new Promise((r) => setTimeout(r, 60));
    expect(sup.getState()).toBe('Polling');
    expect(pollingStarted).toBe(true);
    sup.close();
    expect(pollingStarted).toBe(false);
  });
});
