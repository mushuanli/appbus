/**
 * Server-side hexagonal ports (Auth, OperationStore, EventSource, StreamSource)
 * plus clean reference/in-memory implementations for testing and single-process hosts.
 */

import {
  APPBUS_PROTOCOL_VERSION,
  Cursor,
  EventEnvelope,
  OperationRecord,
  OperationStatus,
  ResyncFrame,
  TerminalGapFrame,
  TerminalOutputChunk,
} from '../core/contracts.js';
import { BusError } from '../core/errors.js';
import { EventReliability } from '../core/policy.js';
import { createUuidV4 } from '../core/uuid.js';
import { ByteRingBuffer } from '../reliability/flow-control.js';

export interface AuthContext {
  userId: string;
  tenantId?: string;
  roles?: string[];
  clientInstanceId?: string;
}

export interface Authorizer {
  authorize(
    auth: AuthContext,
    action: { kind: 'query' | 'command' | 'operation' | 'events' | 'stream'; target: string },
    resourceScope?: string,
  ): boolean | Promise<boolean>;
}

export const allowAllAuthorizer: Authorizer = {
  authorize: () => true,
};

export interface OperationCreateInput {
  operationId: string;
  userId: string;
  resourceScope: string;
  operationType: string;
  requestHash: string;
  expiresAt?: number;
}

export interface OperationStore {
  readonly durable: boolean;
  get(userId: string, operationId: string): Promise<OperationRecord | null>;
  createOrGet(
    input: OperationCreateInput,
  ): Promise<{ created: boolean; record: OperationRecord }>;
  update(
    userId: string,
    operationId: string,
    patch: Partial<Pick<OperationRecord, 'status' | 'result' | 'resultRef' | 'error' | 'taskId' | 'expiresAt'>>,
  ): Promise<OperationRecord>;
}

export function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== 'object') {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map((v) => canonicalJson(v)).join(',')}]`;
  }
  const keys = Object.keys(value as Record<string, unknown>).sort();
  const entries = keys.map(
    (k) => `${JSON.stringify(k)}:${canonicalJson((value as Record<string, unknown>)[k])}`,
  );
  return `{${entries.join(',')}}`;
}

/**
 * Deterministic FNV-1a 64-bit hex hash over canonical JSON (browser/Node portable, no Node crypto needed).
 */
export function computeRequestHash(operationType: string, resourceScope: string, payload: unknown): string {
  const input = `${operationType}\0${resourceScope}\0${canonicalJson(payload)}`;
  let hash = 0xcbf29ce484222325n;
  const prime = 0x100000001b3n;
  const mask = 0xffffffffffffffffn;
  for (let i = 0; i < input.length; i++) {
    hash ^= BigInt(input.charCodeAt(i));
    hash = (hash * prime) & mask;
  }
  return hash.toString(16).padStart(16, '0');
}

/**
 * In-memory OperationStore (for tests / acceleration cache; production L2/L3 should back with SQLite/DB).
 */
export class InMemoryOperationStore implements OperationStore {
  readonly durable: boolean;
  private readonly records = new Map<string, OperationRecord>();
  private readonly byUserAndId = new Map<string, OperationRecord>();

  constructor(options: { durable?: boolean } = {}) {
    this.durable = options.durable ?? false;
  }

  async get(userId: string, operationId: string): Promise<OperationRecord | null> {
    return this.byUserAndId.get(`${userId}:${operationId}`) ?? null;
  }

  async createOrGet(
    input: OperationCreateInput,
  ): Promise<{ created: boolean; record: OperationRecord }> {
    const uniqueKey = `${input.userId}:${input.operationType}:${input.operationId}`;
    const existing = this.records.get(uniqueKey) ?? this.byUserAndId.get(`${input.userId}:${input.operationId}`);

    if (existing) {
      if (existing.operationType !== input.operationType || existing.requestHash !== input.requestHash) {
        throw new BusError({
          code: 'IDEMPOTENCY_MISMATCH',
          message: `Operation ${input.operationId} already exists with different parameters`,
          operationId: input.operationId,
        });
      }
      return { created: false, record: existing };
    }

    const now = Date.now();
    const record: OperationRecord = {
      operationId: input.operationId,
      userId: input.userId,
      resourceScope: input.resourceScope,
      operationType: input.operationType,
      requestHash: input.requestHash,
      status: 'accepted',
      createdAt: now,
      updatedAt: now,
      expiresAt: input.expiresAt,
    };
    this.records.set(uniqueKey, record);
    this.byUserAndId.set(`${input.userId}:${input.operationId}`, record);
    return { created: true, record };
  }

  async update(
    userId: string,
    operationId: string,
    patch: Partial<Pick<OperationRecord, 'status' | 'result' | 'resultRef' | 'error' | 'taskId' | 'expiresAt'>>,
  ): Promise<OperationRecord> {
    const existing = this.byUserAndId.get(`${userId}:${operationId}`);
    if (!existing) {
      throw new BusError({ code: 'NOT_FOUND', message: `Operation not found: ${operationId}` });
    }
    const updated: OperationRecord = {
      ...existing,
      ...patch,
      updatedAt: Date.now(),
    };
    this.records.set(`${userId}:${existing.operationType}:${operationId}`, updated);
    this.byUserAndId.set(`${userId}:${operationId}`, updated);
    return updated;
  }

  listByStatus(status: OperationStatus): OperationRecord[] {
    return Array.from(this.byUserAndId.values()).filter((r) => r.status === status);
  }
}

export interface EventReadResult {
  streamEpoch: string;
  events: EventEnvelope[];
  resync?: ResyncFrame;
  nextCursor?: Cursor;
  hasMore?: boolean;
}

export interface EventSourcePort {
  getStreamEpoch(): string;
  getReplayBoundary?(): Cursor;
  readAfter(params: {
    auth: AuthContext;
    after?: Cursor;
    through?: Cursor;
    streamEpoch?: string;
    scopes?: string[];
    limit?: number;
  }): Promise<EventReadResult>;
  subscribeLive(
    params: { auth: AuthContext; scopes?: string[] },
    listener: (event: EventEnvelope) => void,
  ): () => void;
}

export interface InMemoryEventHubOptions {
  maxJournalSize?: number;
  streamEpoch?: string;
  canAccessScope?: (auth: AuthContext, scope: string) => boolean;
}

/**
 * Unified single-process Event Hub with bounded journal, epoch rotation, and scope authorization.
 */
export class InMemoryEventHub implements EventSourcePort {
  private streamEpoch: string;
  private seq = 0;
  private oldestRetainedSeq = 1;
  private readonly journal: EventEnvelope[] = [];
  private readonly listeners = new Map<
    string,
    { auth: AuthContext; scopes?: Set<string>; listener: (event: EventEnvelope) => void }
  >();
  private readonly maxJournalSize: number;
  private readonly canAccessScope: (auth: AuthContext, scope: string) => boolean;

  constructor(options: InMemoryEventHubOptions = {}) {
    this.maxJournalSize = options.maxJournalSize ?? 2048;
    this.streamEpoch = options.streamEpoch ?? `epoch-${createUuidV4().slice(0, 8)}`;
    this.canAccessScope = options.canAccessScope ?? (() => true);
  }

  getStreamEpoch(): string {
    return this.streamEpoch;
  }

  getReplayBoundary(): Cursor {
    return String(this.seq);
  }

  rotateEpoch(nextEpoch?: string): string {
    this.streamEpoch = nextEpoch ?? `epoch-${createUuidV4().slice(0, 8)}`;
    this.journal.length = 0;
    this.seq = 0;
    this.oldestRetainedSeq = 1;
    return this.streamEpoch;
  }

  publish<T>(params: {
    type: string;
    scope: string;
    payload: T;
    resourceId?: string;
    revision?: number;
    reliability?: EventReliability;
    traceId?: string;
  }): EventEnvelope<T> {
    this.seq += 1;
    const envelope: EventEnvelope<T> = {
      v: APPBUS_PROTOCOL_VERSION,
      eventId: createUuidV4(),
      streamEpoch: this.streamEpoch,
      cursor: String(this.seq),
      type: params.type,
      scope: params.scope,
      resourceId: params.resourceId,
      revision: params.revision,
      timestamp: Date.now(),
      traceId: params.traceId,
      reliability: params.reliability ?? 'state_change',
      payload: params.payload,
    };

    this.journal.push(envelope);
    while (this.journal.length > this.maxJournalSize) {
      this.journal.shift();
      this.oldestRetainedSeq = Number(this.journal[0]?.cursor ?? this.seq + 1);
    }

    for (const sub of this.listeners.values()) {
      if (sub.scopes && sub.scopes.size > 0 && !sub.scopes.has(envelope.scope)) continue;
      if (!this.canAccessScope(sub.auth, envelope.scope)) continue;
      sub.listener(envelope);
    }

    return envelope;
  }

  async readAfter(params: {
    auth: AuthContext;
    after?: Cursor;
    through?: Cursor;
    streamEpoch?: string;
    scopes?: string[];
    limit?: number;
  }): Promise<EventReadResult> {
    const after = Number(params.after ?? 0);
    const through = Number(params.through ?? this.seq);
    const reason = this.replayFailure(after, through, params.streamEpoch);
    if (reason) {
      return {streamEpoch: this.streamEpoch, events: [], resync: {
        type: 'resync', reason, scopes: params.scopes ?? ['*'],
        streamEpoch: this.streamEpoch, snapshotCursor: this.getReplayBoundary(),
      }};
    }
    return this.readPage(params, after, through);
  }

  private replayFailure(after: number, through: number, epoch?: string): ResyncFrame['reason'] | undefined {
    if ((epoch && epoch !== this.streamEpoch) || !Number.isSafeInteger(after) || after < 0 ||
        !Number.isSafeInteger(through) || after > through || through > this.seq) return 'epoch_changed';
    if (after < this.oldestRetainedSeq - 1) return 'history_expired';
  }

  private readPage(params: Parameters<EventSourcePort['readAfter']>[0], after: number, through: number): EventReadResult {
    const limit = Math.max(1, params.limit ?? 256);
    const scopeSet = params.scopes?.length ? new Set(params.scopes) : undefined;
    const matched: EventEnvelope[] = [];
    let hasMore = false;
    const start = Math.max(0, after - this.oldestRetainedSeq + 1);
    for (let index = start; index < this.journal.length; index++) {
      const ev = this.journal[index];
      if (Number(ev.cursor) > through) break;
      if (scopeSet && !scopeSet.has(ev.scope)) continue;
      if (!this.canAccessScope(params.auth, ev.scope)) continue;
      if (matched.length === limit) { hasMore = true; break; }
      matched.push(ev);
    }

    const nextCursor = matched.length > 0 ? matched[matched.length - 1].cursor : params.after;
    return { streamEpoch: this.streamEpoch, events: matched, nextCursor, hasMore };
  }

  subscribeLive(
    params: { auth: AuthContext; scopes?: string[] },
    listener: (event: EventEnvelope) => void,
  ): () => void {
    const id = createUuidV4();
    this.listeners.set(id, {
      auth: params.auth,
      scopes: params.scopes?.length ? new Set(params.scopes) : undefined,
      listener,
    });
    return () => {
      this.listeners.delete(id);
    };
  }
}

export interface StreamSourcePort {
  readOutput(params: {
    auth: AuthContext;
    resourceId: string;
    after?: string;
    maxBytes?: number;
  }): Promise<{
    generation: string;
    chunks: TerminalOutputChunk[];
    gap?: TerminalGapFrame;
    nextOffset: string;
  }>;
  subscribeOutput(
    params: { auth: AuthContext; resourceId: string },
    listener: (chunk: TerminalOutputChunk | TerminalGapFrame) => void,
  ): () => void;
  sendInput(params: { auth: AuthContext; resourceId: string; input: unknown }): Promise<void>;
}

function bytesToBase64(bytes: Uint8Array): string {
  let binary = '';
  for (let i = 0; i < bytes.byteLength; i++) {
    binary += String.fromCharCode(bytes[i]);
  }
  return btoa(binary);
}

interface TerminalSessionState {
  ownerUserId: string;
  generation: string;
  ring: ByteRingBuffer;
  listeners: Map<string, (frame: TerminalOutputChunk | TerminalGapFrame) => void>;
  receivedInputs: unknown[];
}

export class InMemoryTerminalSource implements StreamSourcePort {
  private readonly sessions = new Map<string, TerminalSessionState>();
  private readonly ringCapacityBytes: number;

  constructor(options: { ringCapacityBytes?: number } = {}) {
    this.ringCapacityBytes = options.ringCapacityBytes ?? 4 * 1024 * 1024;
  }

  createSession(terminalId: string, ownerUserId: string, generation = 'gen-1'): void {
    this.sessions.set(terminalId, {
      ownerUserId,
      generation,
      ring: new ByteRingBuffer(this.ringCapacityBytes),
      listeners: new Map(),
      receivedInputs: [],
    });
  }

  recreateSession(terminalId: string, nextGeneration: string): void {
    const existing = this.sessions.get(terminalId);
    if (!existing) {
      throw new BusError({ code: 'NOT_FOUND', message: `Terminal not found: ${terminalId}` });
    }
    existing.generation = nextGeneration;
    existing.ring = new ByteRingBuffer(this.ringCapacityBytes);
    const gap: TerminalGapFrame = {
      type: 'terminal.reset',
      terminalId,
      generation: nextGeneration,
      reason: 'generation_changed',
      nextOffset: '0',
    };
    for (const listener of existing.listeners.values()) {
      listener(gap);
    }
  }

  writeOutput(terminalId: string, data: Uint8Array | string): TerminalOutputChunk {
    const session = this.sessions.get(terminalId);
    if (!session) {
      throw new BusError({ code: 'NOT_FOUND', message: `Terminal not found: ${terminalId}` });
    }
    const bytes = typeof data === 'string' ? new TextEncoder().encode(data) : data;
    const { offset, nextOffset } = session.ring.append(bytes);
    const chunk: TerminalOutputChunk = {
      terminalId,
      generation: session.generation,
      offset: offset.toString(),
      nextOffset: nextOffset.toString(),
      encoding: 'base64',
      data: bytesToBase64(bytes),
    };
    for (const listener of session.listeners.values()) {
      listener(chunk);
    }
    return chunk;
  }

  getReceivedInputs(terminalId: string): unknown[] {
    return this.sessions.get(terminalId)?.receivedInputs ?? [];
  }

  async readOutput(params: {
    auth: AuthContext;
    resourceId: string;
    after?: string;
    maxBytes?: number;
  }) {
    const session = this.requireAuthorizedSession(params.auth, params.resourceId);
    const requested = params.after ? BigInt(params.after) : 0n;
    const res = session.ring.readFrom(requested, params.maxBytes ?? 32 * 1024);

    if (res.gap) {
      const gap: TerminalGapFrame = {
        type: 'terminal.reset',
        terminalId: params.resourceId,
        generation: session.generation,
        reason: 'buffer_expired',
        nextOffset: res.nextOffset.toString(),
        lostBytes: res.lostBytes,
      };
      return {
        generation: session.generation,
        chunks: [],
        gap,
        nextOffset: res.nextOffset.toString(),
      };
    }

    const chunks: TerminalOutputChunk[] =
      res.data.byteLength > 0
        ? [
            {
              terminalId: params.resourceId,
              generation: session.generation,
              offset: res.offset.toString(),
              nextOffset: res.nextOffset.toString(),
              encoding: 'base64',
              data: bytesToBase64(res.data),
            },
          ]
        : [];

    return {
      generation: session.generation,
      chunks,
      nextOffset: res.nextOffset.toString(),
    };
  }

  subscribeOutput(
    params: { auth: AuthContext; resourceId: string },
    listener: (chunk: TerminalOutputChunk | TerminalGapFrame) => void,
  ): () => void {
    const session = this.requireAuthorizedSession(params.auth, params.resourceId);
    const id = createUuidV4();
    session.listeners.set(id, listener);
    return () => {
      session.listeners.delete(id);
    };
  }

  async sendInput(params: { auth: AuthContext; resourceId: string; input: unknown }): Promise<void> {
    const session = this.requireAuthorizedSession(params.auth, params.resourceId);
    session.receivedInputs.push(params.input);
  }

  private requireAuthorizedSession(auth: AuthContext, resourceId: string): TerminalSessionState {
    const session = this.sessions.get(resourceId);
    if (!session) {
      throw new BusError({ code: 'NOT_FOUND', message: `Terminal not found: ${resourceId}` });
    }
    if (session.ownerUserId !== auth.userId) {
      throw new BusError({
        code: 'FORBIDDEN',
        message: `Access denied to terminal ${resourceId}`,
      });
    }
    return session;
  }
}
