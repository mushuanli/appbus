/**
 * Core AppBus contracts, runtime schema interface, operations, events, snapshots, and stream types.
 */

import { BusError } from './errors.js';
import { EventReliability, IdempotencyLevel, SyncMode } from './policy.js';

export const APPBUS_PROTOCOL_VERSION = 1;

export type Cursor = string;

export interface Schema<T> {
  parse(input: unknown): T;
}

export function createSchema<T>(validator: (input: unknown) => T): Schema<T> {
  return { parse: validator };
}

export function validateSchema<T>(schema: Schema<T>, input: unknown, label: string): T {
  try {
    return schema.parse(input);
  } catch (err) {
    if (err instanceof BusError) throw err;
    const msg = err instanceof Error ? err.message : String(err);
    throw new BusError({
      code: 'INVALID_ARGUMENT',
      message: `Schema validation failed for ${label}: ${msg}`,
      cause: err,
    });
  }
}

export interface QueryDefinition<TInput = unknown, TOutput = unknown> {
  input: Schema<TInput>;
  output: Schema<TOutput>;
  safeToRetry?: boolean;
  deadlineMs?: number;
  maxBytes?: number;
  authScope?: string;
}

export interface CommandDefinition<TInput = unknown, TOutput = unknown> {
  input: Schema<TInput>;
  output: Schema<TOutput>;
  idempotency: IdempotencyLevel;
  async?: boolean;
  deadlineMs?: number;
  maxBytes?: number;
  authScope?: string;
}

export interface TopicDefinition<TPayload = unknown> {
  payload: Schema<TPayload>;
  reliability: EventReliability;
  snapshotSupported?: boolean;
  coalescingKey?: (event: EventEnvelope<TPayload>) => string;
}

export interface StreamDefinition<TInput = unknown, TOutput = unknown> {
  input: Schema<TInput>;
  output: Schema<TOutput>;
  /** Terminal / interactive inputs must never auto-replay by default. */
  replayInputOnReconnect?: false;
  maxBytes?: number;
  authScope?: string;
}

export interface Contract {
  readonly protocolVersion?: number;
  readonly queries: Record<string, QueryDefinition<any, any>>;
  readonly commands: Record<string, CommandDefinition<any, any>>;
  readonly topics: Record<string, TopicDefinition<any>>;
  readonly streams: Record<string, StreamDefinition<any, any>>;
}

export type QueryKey<C extends Contract> = keyof C['queries'] & string;
export type CommandKey<C extends Contract> = keyof C['commands'] & string;
export type TopicKey<C extends Contract> = keyof C['topics'] & string;
export type StreamKey<C extends Contract> = keyof C['streams'] & string;

export type QueryInput<C extends Contract, K extends QueryKey<C>> =
  C['queries'][K] extends QueryDefinition<infer I, any> ? I : never;
export type QueryOutput<C extends Contract, K extends QueryKey<C>> =
  C['queries'][K] extends QueryDefinition<any, infer O> ? O : never;

export type CommandInput<C extends Contract, K extends CommandKey<C>> =
  C['commands'][K] extends CommandDefinition<infer I, any> ? I : never;
export type CommandOutput<C extends Contract, K extends CommandKey<C>> =
  C['commands'][K] extends CommandDefinition<any, infer O> ? O : never;

export type TopicPayload<C extends Contract, K extends TopicKey<C>> =
  C['topics'][K] extends TopicDefinition<infer P> ? P : never;

export type StreamInput<C extends Contract, K extends StreamKey<C>> =
  C['streams'][K] extends StreamDefinition<infer I, any> ? I : never;
export type StreamOutput<C extends Contract, K extends StreamKey<C>> =
  C['streams'][K] extends StreamDefinition<any, infer O> ? O : never;

export type OperationStatus = 'accepted' | 'running' | 'succeeded' | 'failed' | 'unknown';

export interface Operation<T = unknown> {
  operationId: string;
  status: OperationStatus;
  result?: T;
  resultRef?: string;
  error?: BusError;
  taskId?: string;
}

export interface OperationRecord<T = unknown> extends Operation<T> {
  userId: string;
  resourceScope: string;
  operationType: string;
  requestHash: string;
  createdAt: number;
  updatedAt: number;
  expiresAt?: number;
}

export type InteractionStatus = 'pending' | 'approved' | 'rejected' | 'expired' | 'cancelled';

export interface InteractionRequest<TPayload = unknown, TResponse = unknown> {
  interactionId: string;
  userId: string;
  resourceScope: string;
  kind: string;
  status: InteractionStatus;
  payload: TPayload;
  response?: TResponse;
  createdAt: number;
  updatedAt: number;
  expiresAt?: number;
}

export interface EventEnvelope<T = unknown> {
  v: number;
  eventId: string;
  streamEpoch: string;
  cursor: Cursor;
  type: string;
  scope: string;
  resourceId?: string;
  revision?: number;
  timestamp: number;
  traceId?: string;
  reliability?: EventReliability;
  payload: T;
}

export type ResyncReason =
  | 'notification_overflow'
  | 'history_expired'
  | 'sequence_gap'
  | 'epoch_changed';

export interface ResyncFrame {
  type: 'resync';
  reason: ResyncReason;
  scopes: string[];
  streamEpoch?: string;
  snapshotCursor?: Cursor;
}

export interface Snapshot<T = unknown> {
  data: T;
  revision: number;
  streamEpoch: string;
  snapshotCursor: Cursor;
}

export interface TerminalOutputChunk {
  terminalId: string;
  generation: string;
  offset: string;
  nextOffset: string;
  encoding: 'base64';
  data: string;
}

export interface TerminalGapFrame {
  type: 'terminal.reset';
  terminalId: string;
  generation: string;
  reason: 'buffer_expired' | 'generation_changed';
  nextOffset: string;
  lostBytes?: number;
}

export type TransportKind = 'http' | 'sse' | 'polling' | 'websocket';

export interface BusCapabilities {
  protocolVersion: number;
  transports: TransportKind[];
  durableIdempotency: boolean;
  features: {
    resync?: boolean;
    eventBatch?: boolean;
    dedicatedStreams?: boolean;
    longPolling?: boolean;
  };
}

export interface CallOptions {
  signal?: AbortSignal;
  deadlineMs?: number;
  traceId?: string;
  projectId?: string;
}

export interface CommandOptions extends CallOptions {
  operationId: string;
  resourceScope?: string;
}

export type EventHandler<C extends Contract, K extends TopicKey<C>> = (
  event: EventEnvelope<TopicPayload<C, K>>,
) => void | Promise<void>;

export interface SubscribeOptions {
  scopes?: string[];
  after?: Cursor;
  syncMode?: SyncMode;
  onResync?: (frame: ResyncFrame) => void | Promise<void>;
  onError?: (error: BusError) => void;
}

export interface Subscription {
  close(): void;
}

export interface StreamOptions {
  resourceId: string;
  after?: Cursor;
  signal?: AbortSignal;
  onGap?: (gap: TerminalGapFrame) => void;
  onStateChange?: (state: string) => void;
}

export interface AppStream<In, Out> {
  readonly output: AsyncIterable<Out>;
  send(input: In): Promise<void>;
  close(): Promise<void>;
}

export interface AppBus<C extends Contract> {
  capabilities(opt?: CallOptions): Promise<BusCapabilities>;
  request<K extends QueryKey<C>>(
    key: K,
    input: QueryInput<C, K>,
    opt?: CallOptions,
  ): Promise<QueryOutput<C, K>>;
  command<K extends CommandKey<C>>(
    key: K,
    input: CommandInput<C, K>,
    opt: CommandOptions,
  ): Promise<Operation<CommandOutput<C, K>>>;
  getOperation<T = unknown>(operationId: string, opt?: CallOptions): Promise<Operation<T>>;
  subscribe<K extends TopicKey<C>>(
    topic: K,
    handler: EventHandler<C, K>,
    opt?: SubscribeOptions,
  ): Subscription;
  stream<K extends StreamKey<C>>(
    key: K,
    opt: StreamOptions,
  ): AppStream<StreamInput<C, K>, StreamOutput<C, K>>;
  close(): Promise<void>;
}
