import { describe, expect, it } from 'vitest';
import {
  APPBUS_PROTOCOL_VERSION,
  AppBusServerRouter,
  BusError,
  Contract,
  createAppBusClient,
  createSchema,
  CursorTracker,
  DedicatedAppStream,
  EventEnvelope,
  EventStreamSession,
  FakeTransport,
  InMemoryBusMetrics,
  InMemoryEventHub,
  InMemoryOperationStore,
  InMemoryTerminalSource,
  ResyncCoordinator,
  TerminalGapFrame,
} from '../../src/index.js';

const chaosContract = {
  protocolVersion: APPBUS_PROTOCOL_VERSION,
  queries: {
    'rooms.list': {
      input: createSchema((v) => v as { projectId: string }),
      output: createSchema((v) => v as string[]),
      safeToRetry: true,
    },
  },
  commands: {
    'tasks.submit': {
      input: createSchema((v) => v as { prompt: string }),
      output: createSchema((v) => v as { taskId: string }),
      idempotency: 'L2_RECORD' as const,
    },
  },
  topics: {
    'rooms.changed': {
      payload: createSchema((v) => v as { value: string }),
      reliability: 'state_change' as const,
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

describe('Chaos & Fault-Injection Acceptance Matrix', () => {
  it('F01: SSE failure does not cascade into REST queries', async () => {
    const fake = new FakeTransport();
    fake.queryHandlers.set('rooms.list', () => ['r1', 'r2']);

    const client = createAppBusClient({
      contract: chaosContract,
      baseUrl: 'https://nestos.local',
      transport: fake,
      fetchImpl: (async () => {
        throw new TypeError('Failed to fetch SSE stream');
      }) as typeof fetch,
      supervisorConfig: { baseBackoffMs: 10, maxBackoffMs: 20, failuresBeforePolling: 2 },
    });

    const sub = client.subscribe('rooms.changed', () => {});
    const rooms = await client.request('rooms.list', { projectId: 'p1' });
    expect(rooms).toEqual(['r1', 'r2']);

    sub.close();
    await client.close();
  });

  it('F03: Command response loss reconciles via Operation ID and preserves unknown when unreachable', async () => {
    const fake = new FakeTransport();
    let executions = 0;
    fake.commandHandlers.set('tasks.submit', (_input, meta) => {
      executions += 1;
      return {
        operationId: meta.operationId!,
        status: 'succeeded',
        result: { taskId: 'task-1' },
      };
    });

    // Case 1: Response lost after server executed; reconciliation recovers real result without re-executing.
    fake.faults.dropCommandResponseAfterExecute = true;
    const client = createAppBusClient({
      contract: chaosContract,
      transport: fake,
      durableIdempotencyReady: false, // force no blind replay
      reconcileUnknownOutcome: true,
    });
    const op = await client.command('tasks.submit', { prompt: 'run' }, { operationId: 'op-f03-1' });
    expect(op.status).toBe('succeeded');
    expect(op.result).toEqual({ taskId: 'task-1' });
    expect(executions).toBe(1);

    // Case 2: Operation unreachable -> returns explicit status: 'unknown' instead of faking failure.
    const metrics = new InMemoryBusMetrics();
    const client2 = createAppBusClient({
      contract: chaosContract,
      transport: fake,
      durableIdempotencyReady: false,
      reconcileUnknownOutcome: false,
      metrics,
    });
    fake.faults.nextCommandError = new BusError({
      code: 'CONNECTION_LOST',
      message: 'network dropped',
      outcome: 'unknown',
    });
    const unknownOp = await client2.command('tasks.submit', { prompt: 'run2' }, { operationId: 'op-f03-2' });
    expect(unknownOp.status).toBe('unknown');
    expect(unknownOp.error?.outcome).toBe('unknown');
    expect(metrics.getCounter('bus_operation_unknown_total', { module: 'tasks.submit', code: 'CONNECTION_LOST' })).toBe(1);
  });

  it('F05/F13: Same Idempotency-Key with different payload is rejected with 409 IDEMPOTENCY_MISMATCH', async () => {
    const router = new AppBusServerRouter({
      contract: chaosContract,
      operationStore: new InMemoryOperationStore({ durable: true }),
    });
    router.registerCommand('tasks.submit', async () => ({ taskId: 't-1' }));

    const first = await router.handle({
      method: 'POST',
      path: '/api/v1/bus/command/tasks.submit',
      headers: { 'idempotency-key': 'op-same' },
      body: { prompt: 'hello' },
      auth: { userId: 'u1' },
    });
    expect(first.status).toBe(200);

    const conflict = await router.handle({
      method: 'POST',
      path: '/api/v1/bus/command/tasks.submit',
      headers: { 'idempotency-key': 'op-same' },
      body: { prompt: 'different payload' },
      auth: { userId: 'u1' },
    });
    expect(conflict.status).toBe(409);
    expect((conflict.body as any).error.code).toBe('IDEMPOTENCY_MISMATCH');
  });

  it('F06: Notification flood keeps slow consumer bounded and isolates healthy subscribers', async () => {
    const hub = new InMemoryEventHub({ maxJournalSize: 500 });
    let slowClosed = false;
    let healthyCount = 0;

    const slowSession = new EventStreamSession({
      eventSource: hub,
      auth: { userId: 'slow' },
      maxQueueItems: 4,
      sink: {
        write: () => false, // Always backpressured
        onceDrain: () => {}, // Never drains
        end: () => {
          slowClosed = true;
        },
      },
    });
    const healthySession = new EventStreamSession({
      eventSource: hub,
      auth: { userId: 'healthy' },
      sink: {
        write: () => {
          healthyCount += 1;
          return true;
        },
        end: () => {},
      },
    });

    await slowSession.start();
    await healthySession.start();

    for (let i = 1; i <= 50; i++) {
      hub.publish({
        type: 'rooms.changed',
        scope: 'p1',
        revision: i,
        reliability: 'state_change',
        payload: { value: `v${i}` },
      });
    }

    expect(slowClosed).toBe(true);
    expect(healthyCount).toBe(50);
    healthySession.close();
  });

  it('resumes a same-account subscriber across replay pages before delivering live events', async () => {
    const hub = new InMemoryEventHub();
    const auth = {userId: 'same-account'};
    const publish = (scope = 'board') => hub.publish({type: 'rooms.changed', scope, payload: {}});
    const beforeDisconnect = publish();
    const live: string[] = [];
    const online = new EventStreamSession({
      eventSource: hub, auth, after: beforeDisconnect.cursor, scopes: ['board'],
      sink: {write: chunk => {live.push(JSON.parse(chunk.split('data: ')[1]).cursor); return true;}, end() {}},
    });
    await online.start();
    const missed = Array.from({length: 300}, () => {publish('other-board'); return publish().cursor;});
    const resumed: string[] = [];
    let drain: (() => void) | undefined;
    const reconnect = new EventStreamSession({
      eventSource: hub, auth, after: beforeDisconnect.cursor, streamEpoch: beforeDisconnect.streamEpoch, scopes: ['board'],
      sink: {
        write: chunk => {resumed.push(JSON.parse(chunk.split('data: ')[1]).cursor); return resumed.length > 1;},
        onceDrain: callback => {drain = callback;}, end() {},
      },
    });
    try {
      const starting = reconnect.start();
      await Promise.resolve();
      const duringReplay = publish().cursor;
      expect(drain).toBeDefined();
      drain!();
      await starting;
      expect(resumed).toEqual([...missed, duringReplay]);
      reconnect.close();
      const latest = publish().cursor;
      expect(live).toEqual([...missed, duringReplay, latest]);
      expect(resumed).not.toContain(latest);
    } finally {reconnect.close(); online.close();}
  });

  it('uses the epoch to detect restart even when the old numeric cursor still exists', async () => {
    const hub = new InMemoryEventHub({streamEpoch: 'first'});
    const old = hub.publish({type: 'rooms.changed', scope: 'board', payload: {}});
    hub.rotateEpoch('second');
    hub.publish({type: 'rooms.changed', scope: 'board', payload: {}});
    const page = await hub.readAfter({auth: {userId: 'same-account'}, after: old.cursor, streamEpoch: old.streamEpoch});
    expect(page).toMatchObject({events: [], resync: {reason: 'epoch_changed', streamEpoch: 'second', snapshotCursor: '1'}});
  });

  it('F07 & F19: Resync prevents version rollback (101 -> 100) and preserves local unsaved drafts', async () => {
    const tracker = new CursorTracker();
    let serverState = { value: 'v100', revision: 100 };
    const localDraft = { unsavedText: 'user typing...' };

    let resolveSnapshot!: (snap: any) => void;
    const coordinator = new ResyncCoordinator<{ value: string }>({
      scope: 'project:p1',
      cursorTracker: tracker,
      fetchSnapshot: () =>
        new Promise((resolve) => {
          resolveSnapshot = resolve;
        }),
      applySnapshot: (snap) => {
        // Only updates server state; never touches localDraft.
        serverState = { value: snap.data.value, revision: snap.revision };
      },
      applyEvent: (ev) => {
        serverState = {
          value: (ev.payload as { value: string }).value,
          revision: ev.revision ?? serverState.revision,
        };
      },
    });

    // Trigger resync -> enters RESYNCING and waits for snapshot(rev=100, cursor=100).
    const resyncPromise = coordinator.triggerResync({
      type: 'resync',
      reason: 'sequence_gap',
      scopes: ['project:p1'],
    });

    // While snapshot is in flight, event rev=101 arrives and is buffered.
    const ev101: EventEnvelope = {
      v: 1,
      eventId: 'ev-101',
      streamEpoch: 'e1',
      cursor: '101',
      type: 'rooms.changed',
      scope: 'project:p1',
      revision: 101,
      timestamp: Date.now(),
      payload: { value: 'v101' },
    };
    await coordinator.ingestEvent(ev101);

    // Older snapshot(rev=100) returns now.
    resolveSnapshot({
      data: { value: 'v100' },
      revision: 100,
      streamEpoch: 'e1',
      snapshotCursor: '100',
    });

    await resyncPromise;

    // Final state MUST be v101 (no rollback to v100), and localDraft is untouched.
    expect(serverState).toEqual({ value: 'v101', revision: 101 });
    expect(localDraft.unsavedText).toBe('user typing...');
    expect(tracker.getAppliedCursor()).toBe('101');
  });

  it('F08/F20: Epoch change triggers automatic resync', async () => {
    const tracker = new CursorTracker();
    tracker.markApplied({
      eventId: 'ev-1',
      cursor: '10',
      streamEpoch: 'e1',
      scope: 'p1',
      revision: 10,
    });

    let snapshotFetches = 0;
    const coordinator = new ResyncCoordinator<{ value: string }>({
      scope: 'p1',
      cursorTracker: tracker,
      fetchSnapshot: async () => {
        snapshotFetches += 1;
        return { data: { value: 'fresh-e2' }, revision: 1, streamEpoch: 'e2', snapshotCursor: '1' };
      },
      applySnapshot: () => {},
      applyEvent: () => {},
    });

    await coordinator.ingestEvent({
      v: 1,
      eventId: 'ev-2',
      streamEpoch: 'e2',
      cursor: '1',
      type: 'rooms.changed',
      scope: 'p1',
      revision: 1,
      timestamp: Date.now(),
      payload: { value: 'fresh-e2' },
    });

    expect(snapshotFetches).toBe(1);
    expect(tracker.getStreamEpoch()).toBe('e2');
  });

  it('F10 & F12: Terminal rejects cross-user access and reports generation reset without replaying input', async () => {
    const termSource = new InMemoryTerminalSource({ ringCapacityBytes: 2048 });
    termSource.createSession('term-1', 'alice', 'gen-1');
    termSource.writeOutput('term-1', 'hello world');

    // Cross-user access denied (F12).
    await expect(
      termSource.readOutput({ auth: { userId: 'bob' }, resourceId: 'term-1', after: '0' }),
    ).rejects.toMatchObject({ code: 'FORBIDDEN' });

    // Generation change reported explicitly via onGap (F10).
    const fake = new FakeTransport();
    const gaps: TerminalGapFrame[] = [];
    fake.streamOutputs.set('term-1', {
      generation: 'gen-2',
      chunks: [],
      gap: {
        type: 'terminal.reset',
        terminalId: 'term-1',
        generation: 'gen-2',
        reason: 'generation_changed',
        nextOffset: '0',
      },
      nextOffset: '0',
    });

    const stream = new DedicatedAppStream({
      transport: fake,
      resourceId: 'term-1',
      onGap: (g) => gaps.push(g),
    });

    await new Promise((r) => setTimeout(r, 10));
    expect(gaps).toHaveLength(1);
    expect(gaps[0].reason).toBe('generation_changed');
    expect(fake.sentStreamInputs).toHaveLength(0);
    await stream.close();
  });
});
