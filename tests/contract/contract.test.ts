import { describe, expect, it } from 'vitest';
import {
  APPBUS_PROTOCOL_VERSION,
  AppBusServerRouter,
  BusError,
  Contract,
  createAppBusClient,
  createSchema,
  FakeTransport,
  InMemoryOperationStore,
  parseWireError,
} from '../../src/index.js';

const testContract = {
  protocolVersion: APPBUS_PROTOCOL_VERSION,
  queries: {
    'rooms.list': {
      input: createSchema((v) => {
        if (!v || typeof (v as any).projectId !== 'string') throw new Error('projectId required');
        return v as { projectId: string };
      }),
      output: createSchema((v) => {
        if (!Array.isArray(v)) throw new Error('array expected');
        return v as Array<{ id: string; name: string }>;
      }),
      safeToRetry: true,
    },
  },
  commands: {
    'rooms.create': {
      input: createSchema((v) => {
        if (!v || typeof (v as any).name !== 'string') throw new Error('name required');
        return v as { name: string };
      }),
      output: createSchema((v) => {
        if (!v || typeof (v as any).id !== 'string') throw new Error('id required');
        return v as { id: string };
      }),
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

describe('Contract validation & Wire error golden fixtures', () => {
  it('serializes and parses golden wire error envelope', () => {
    const err = new BusError({
      code: 'OPERATION_IN_PROGRESS',
      message: 'Operation pending',
      requestId: 'req-1',
      operationId: 'op-1',
    });
    const wire = err.toWire();
    expect(wire).toEqual({
      error: {
        code: 'OPERATION_IN_PROGRESS',
        message: 'Operation pending',
        retryable: true,
        outcome: 'unknown',
        severity: 'transient',
        requestId: 'req-1',
        operationId: 'op-1',
      },
    });
    const parsed = parseWireError(wire, 202);
    expect(parsed?.code).toBe('OPERATION_IN_PROGRESS');
    expect(parsed?.outcome).toBe('unknown');
    expect(parsed?.operationId).toBe('op-1');
  });

  it('rejects unregistered methods and invalid schemas on both client and server', async () => {
    const fake = new FakeTransport();
    const client = createAppBusClient({ contract: testContract, transport: fake });

    await expect((client as any).request('unknown.method', {})).rejects.toMatchObject({
      code: 'INVALID_ARGUMENT',
    });
    await expect(client.request('rooms.list', { projectId: 123 as any })).rejects.toMatchObject({
      code: 'INVALID_ARGUMENT',
    });
    await expect(
      client.command('rooms.create', { name: 'r1' }, { operationId: '' }),
    ).rejects.toMatchObject({ code: 'INVALID_ARGUMENT' });

    const router = new AppBusServerRouter({
      contract: testContract,
      operationStore: new InMemoryOperationStore({ durable: true }),
    });
    const res = await router.handle({
      method: 'POST',
      path: '/api/v1/bus/query/__proto__',
      headers: {},
      body: {},
      auth: { userId: 'u1' },
    });
    expect(res.status).toBe(404);
  });

  it('fails explicitly on incompatible protocol version', async () => {
    const fake = new FakeTransport();
    fake.capabilitiesResponse = { ...fake.capabilitiesResponse, protocolVersion: 99 };
    const client = createAppBusClient({ contract: testContract, transport: fake });
    await expect(client.capabilities()).rejects.toMatchObject({ code: 'VERSION_UNSUPPORTED' });
  });
});
