/**
 * Programmable in-memory FakeTransport for unit, contract, integration, and chaos tests.
 */

import {
  APPBUS_PROTOCOL_VERSION,
  BusCapabilities,
  Cursor,
  EventEnvelope,
  Operation,
  ResyncFrame,
} from '../core/contracts.js';
import { BusError } from '../core/errors.js';
import {
  AppBusHttpTransport,
  EventBatchResponse,
  StreamOutputPage,
  TransportRequestMeta,
} from './http.js';

export interface FakeFaultScript {
  nextQueryError?: BusError | (() => BusError | null);
  nextCommandError?: BusError | (() => BusError | null);
  dropCommandResponseAfterExecute?: boolean;
  blockSse?: boolean;
  latencyMs?: number;
}

export class FakeTransport implements AppBusHttpTransport {
  readonly queryHandlers = new Map<string, (input: unknown, meta: TransportRequestMeta) => unknown | Promise<unknown>>();
  readonly commandHandlers = new Map<
    string,
    (input: unknown, meta: TransportRequestMeta) => Operation<unknown> | Promise<Operation<unknown>>
  >();
  readonly operations = new Map<string, Operation<unknown>>();
  readonly eventJournal: EventEnvelope[] = [];
  readonly streamOutputs = new Map<string, StreamOutputPage>();
  readonly sentStreamInputs: Array<{ resourceId: string; input: unknown }> = [];

  streamEpoch = 'epoch-1';
  capabilitiesResponse: BusCapabilities = {
    protocolVersion: APPBUS_PROTOCOL_VERSION,
    transports: ['http', 'sse', 'polling'],
    durableIdempotency: true,
    features: { resync: true, eventBatch: true, dedicatedStreams: true },
  };
  faults: FakeFaultScript = {};
  pendingResync: ResyncFrame | undefined;
  queryCallCount = 0;
  commandCallCount = 0;

  async capabilities(_meta: TransportRequestMeta): Promise<BusCapabilities> {
    await this.maybeDelay();
    return this.capabilitiesResponse;
  }

  async query<TOut>(method: string, input: unknown, meta: TransportRequestMeta): Promise<TOut> {
    this.queryCallCount += 1;
    await this.maybeDelay();
    this.maybeThrow(this.faults.nextQueryError, () => {
      if (typeof this.faults.nextQueryError !== 'function') {
        this.faults.nextQueryError = undefined;
      }
    });
    const handler = this.queryHandlers.get(method);
    if (!handler) {
      throw new BusError({ code: 'NOT_FOUND', message: `Unknown query method: ${method}` });
    }
    return (await handler(input, meta)) as TOut;
  }

  async command<TOut>(
    method: string,
    input: unknown,
    meta: TransportRequestMeta,
  ): Promise<Operation<TOut>> {
    this.commandCallCount += 1;
    await this.maybeDelay();
    this.maybeThrow(this.faults.nextCommandError, () => {
      if (typeof this.faults.nextCommandError !== 'function') {
        this.faults.nextCommandError = undefined;
      }
    });
    const handler = this.commandHandlers.get(method);
    if (!handler) {
      throw new BusError({ code: 'NOT_FOUND', message: `Unknown command method: ${method}` });
    }
    const op = await handler(input, meta);
    this.operations.set(op.operationId, op);
    if (this.faults.dropCommandResponseAfterExecute) {
      this.faults.dropCommandResponseAfterExecute = false;
      throw new BusError({
        code: 'CONNECTION_LOST',
        message: 'Simulated response loss after server execution',
        outcome: 'unknown',
        operationId: op.operationId,
      });
    }
    return op as Operation<TOut>;
  }

  async getOperation<TOut>(operationId: string, _meta: TransportRequestMeta): Promise<Operation<TOut>> {
    await this.maybeDelay();
    const op = this.operations.get(operationId);
    if (!op) {
      throw new BusError({ code: 'NOT_FOUND', message: `Operation not found: ${operationId}` });
    }
    return op as Operation<TOut>;
  }

  async pollEvents(
    params: { after?: Cursor; streamEpoch?: string; scopes?: string[]; waitMs?: number },
    _meta: TransportRequestMeta,
  ): Promise<EventBatchResponse> {
    await this.maybeDelay();
    if (this.pendingResync) {
      const resync = this.pendingResync;
      this.pendingResync = undefined;
      return { streamEpoch: this.streamEpoch, events: [], resync };
    }
    const afterNum = params.after ? Number(params.after) : 0;
    const filtered = this.eventJournal.filter((ev) => {
      const cur = Number(ev.cursor);
      if (Number.isFinite(cur) && Number.isFinite(afterNum) && cur <= afterNum) return false;
      if (params.scopes && params.scopes.length > 0 && !params.scopes.includes(ev.scope)) {
        return false;
      }
      return true;
    });
    const nextCursor = filtered.length > 0 ? filtered[filtered.length - 1].cursor : params.after;
    return { streamEpoch: this.streamEpoch, events: filtered, nextCursor };
  }

  async readStreamOutput(
    resourceId: string,
    _cursor: string | undefined,
    _meta: TransportRequestMeta,
  ): Promise<StreamOutputPage> {
    await this.maybeDelay();
    return (
      this.streamOutputs.get(resourceId) ?? {
        generation: 'gen-1',
        chunks: [],
        nextOffset: '0',
      }
    );
  }

  async sendStreamInput(
    resourceId: string,
    input: unknown,
    _meta: TransportRequestMeta,
  ): Promise<void> {
    await this.maybeDelay();
    this.sentStreamInputs.push({ resourceId, input });
  }

  async probeHealth(): Promise<boolean> {
    return true;
  }

  private async maybeDelay(): Promise<void> {
    if (this.faults.latencyMs && this.faults.latencyMs > 0) {
      await new Promise((r) => setTimeout(r, this.faults.latencyMs));
    }
  }

  private maybeThrow(
    errOrFn: BusError | (() => BusError | null) | undefined,
    onConsume: () => void,
  ): void {
    if (!errOrFn) return;
    const err = typeof errOrFn === 'function' ? errOrFn() : errOrFn;
    onConsume();
    if (err) throw err;
  }
}
