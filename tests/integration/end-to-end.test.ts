import { describe, expect, it } from 'vitest';
import {
  APPBUS_PROTOCOL_VERSION,
  AppBusServerRouter,
  Contract,
  createAppBusClient,
  createSchema,
  EventStreamSession,
  InMemoryBusMetrics,
  InMemoryEventHub,
  InMemoryOperationStore,
  InMemoryTerminalSource,
  SseParser,
} from '../../src/index.js';
import { AppBusHttpTransport, TransportRequestMeta } from '../../src/transports/http.js';

const roomsContract = {
  protocolVersion: APPBUS_PROTOCOL_VERSION,
  queries: {
    'rooms.list': {
      input: createSchema((v) => v as { projectId: string }),
      output: createSchema((v) => v as Array<{ id: string; title: string }>),
      safeToRetry: true,
    },
  },
  commands: {
    'rooms.create': {
      input: createSchema((v) => v as { projectId: string; title: string }),
      output: createSchema((v) => v as { id: string; title: string }),
      idempotency: 'L2_RECORD' as const,
    },
  },
  topics: {
    'rooms.changed': {
      payload: createSchema((v) => v as { roomId: string }),
      reliability: 'invalidation' as const,
    },
  },
  streams: {
    terminal: {
      input: createSchema((v) => v as { data: string }),
      output: createSchema((v) => v),
      replayInputOnReconnect: false as const,
    },
  },
} satisfies Contract;

function createInProcessTransport(
  router: AppBusServerRouter<typeof roomsContract>,
  userId: string,
): AppBusHttpTransport {
  const send = async (
    method: string,
    path: string,
    body: unknown,
    meta: TransportRequestMeta,
    query?: Record<string, string | undefined>,
  ) => {
    const headers: Record<string, string> = {
      'x-request-id': meta.requestId,
      'x-appbus-version': String(APPBUS_PROTOCOL_VERSION),
    };
    if (meta.operationId) headers['idempotency-key'] = meta.operationId;
    const res = await router.handle({
      method,
      path,
      query,
      headers,
      body,
      auth: { userId },
      signal: meta.signal,
    });
    if (res.status >= 400) {
      const errObj = (res.body as any)?.error;
      const { BusError } = await import('../../src/core/errors.js');
      throw new BusError({
        code: errObj?.code ?? 'INTERNAL_ERROR',
        message: errObj?.message ?? `HTTP ${res.status}`,
        httpStatus: res.status,
      });
    }
    return res.body;
  };

  return {
    capabilities: (meta) => send('GET', '/api/v1/bus/capabilities', undefined, meta) as any,
    query: (m, input, meta) => send('POST', `/api/v1/bus/query/${m}`, input, meta) as any,
    command: (m, input, meta) => send('POST', `/api/v1/bus/command/${m}`, input, meta) as any,
    getOperation: (id, meta) => send('GET', `/api/v1/operations/${id}`, undefined, meta) as any,
    pollEvents: (params, meta) =>
      send('GET', '/api/v1/bus/event-batch', undefined, meta, {
        after: params.after,
        scopes: params.scopes?.join(','),
      }) as any,
    readStreamOutput: (id, cursor, meta) =>
      send('GET', `/api/v1/terminals/${id}/output`, undefined, meta, { cursor }) as any,
    sendStreamInput: async (id, input, meta) => {
      await send('POST', `/api/v1/terminals/${id}/input`, input, meta);
    },
  };
}

describe('Client <-> Server End-to-End Integration', () => {
  it('executes stateless Rooms query, idempotent command, event batch, and SSE EventStreamSession', async () => {
    const store = new InMemoryOperationStore({ durable: true });
    const eventHub = new InMemoryEventHub();
    const terminalSource = new InMemoryTerminalSource();
    terminalSource.createSession('term-1', 'alice');

    const rooms: Array<{ id: string; title: string }> = [];
    let createExecutions = 0;

    const router = new AppBusServerRouter({
      contract: roomsContract,
      operationStore: store,
      eventSource: eventHub,
      streamSource: terminalSource,
    });

    router.registerQuery('rooms.list', async () => [...rooms]);
    router.registerCommand('rooms.create', async (input) => {
      createExecutions += 1;
      const created = { id: `room-${createExecutions}`, title: input.title };
      rooms.push(created);
      eventHub.publish({
        type: 'rooms.changed',
        scope: `project:${input.projectId}`,
        resourceId: created.id,
        revision: createExecutions,
        reliability: 'invalidation',
        payload: { roomId: created.id },
      });
      return created;
    });

    const metrics = new InMemoryBusMetrics();
    const client = createAppBusClient({
      contract: roomsContract,
      transport: createInProcessTransport(router, 'alice'),
      metrics,
    });

    const caps = await client.capabilities();
    expect(caps.durableIdempotency).toBe(true);

    // Same operationId submitted twice executes domain handler exactly once.
    const op1 = await client.command(
      'rooms.create',
      { projectId: 'p1', title: 'Design Room' },
      { operationId: 'op-room-1' },
    );
    const op2 = await client.command(
      'rooms.create',
      { projectId: 'p1', title: 'Design Room' },
      { operationId: 'op-room-1' },
    );
    expect(op1.status).toBe('succeeded');
    expect(op2.result).toEqual(op1.result);
    expect(createExecutions).toBe(1);

    const list = await client.request('rooms.list', { projectId: 'p1' });
    expect(list).toHaveLength(1);

    // Verify EventStreamSession replays journal and streams live events cleanly.
    const receivedFrames: string[] = [];
    const parser = new SseParser({ onFrame: (f) => receivedFrames.push(f.data) });
    const session = new EventStreamSession({
      eventSource: eventHub,
      auth: { userId: 'alice' },
      scopes: ['project:p1'],
      heartbeatIntervalMs: 60_000,
      sink: {
        write: (chunk) => {
          parser.feed(new TextEncoder().encode(chunk));
          return true;
        },
        end: () => {},
      },
    });
    await session.start();

    eventHub.publish({
      type: 'rooms.changed',
      scope: 'project:p1',
      resourceId: 'room-2',
      revision: 2,
      reliability: 'invalidation',
      payload: { roomId: 'room-2' },
    });

    expect(receivedFrames).toHaveLength(2);
    expect(JSON.parse(receivedFrames[0]).payload).toEqual({ roomId: 'room-1' });
    expect(JSON.parse(receivedFrames[1]).payload).toEqual({ roomId: 'room-2' });

    session.close();
    await client.close();
  });
});
