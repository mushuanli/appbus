/**
 * Per-subscriber priority & coalescing bounded queue + Terminal ByteRingBuffer.
 */

import { EventEnvelope, ResyncFrame } from '../core/contracts.js';
import { EventReliability } from '../core/policy.js';

export type QueueFrame =
  | { kind: 'control'; frame: ResyncFrame; bytes: number }
  | { kind: 'event'; event: EventEnvelope; reliability: EventReliability; bytes: number };

export interface BoundedQueueOptions {
  maxItems?: number;
  maxBytes?: number;
  coalescingKey?: (event: EventEnvelope) => string;
}

export interface EnqueueResult {
  accepted: boolean;
  coalesced: boolean;
  droppedTelemetry: boolean;
  overflowed: boolean;
}

const DEFAULT_MAX_ITEMS = 256;
const DEFAULT_MAX_BYTES = 1024 * 1024; // 1 MiB

function defaultCoalescingKey(event: EventEnvelope): string {
  return `${event.scope}:${event.type}:${event.resourceId ?? ''}`;
}

export function estimateBytes(value: unknown): number {
  return new TextEncoder().encode(JSON.stringify(value)).byteLength;
}

/**
 * Priority queues: Control > Reliable (business_event / state_change) > Coalescing (invalidation) > Telemetry.
 */
export class BoundedSubscriberQueue {
  private readonly controlQueue: QueueFrame[] = [];
  private readonly reliableQueue: QueueFrame[] = [];
  private readonly coalescingMap = new Map<string, QueueFrame>();
  private readonly telemetryMap = new Map<string, QueueFrame>();
  private totalItems = 0;
  private totalBytes = 0;

  private readonly maxItems: number;
  private readonly maxBytes: number;
  private readonly coalescingKey: (event: EventEnvelope) => string;

  constructor(options: BoundedQueueOptions = {}) {
    this.maxItems = options.maxItems ?? DEFAULT_MAX_ITEMS;
    this.maxBytes = options.maxBytes ?? DEFAULT_MAX_BYTES;
    this.coalescingKey = options.coalescingKey ?? defaultCoalescingKey;
  }

  get size(): number {
    return this.totalItems;
  }

  get bytes(): number {
    return this.totalBytes;
  }

  enqueueControl(frame: ResyncFrame): EnqueueResult {
    const bytes = estimateBytes(frame);
    this.controlQueue.push({ kind: 'control', frame, bytes });
    this.totalItems += 1;
    this.totalBytes += bytes;
    return { accepted: true, coalesced: false, droppedTelemetry: false, overflowed: false };
  }

  enqueueEvent(event: EventEnvelope, reliability?: EventReliability): EnqueueResult {
    const level = reliability ?? event.reliability ?? 'state_change';
    const bytes = estimateBytes(event);

    if (level === 'telemetry') {
      return this.enqueueTelemetry(event, bytes);
    }
    if (level === 'invalidation') {
      return this.enqueueCoalescing(event, bytes);
    }
    if (this.wouldExceed(1, bytes)) {
      this.evictTelemetry();
    }
    if (this.wouldExceed(1, bytes)) {
      return { accepted: false, coalesced: false, droppedTelemetry: false, overflowed: true };
    }
    this.reliableQueue.push({ kind: 'event', event, reliability: level, bytes });
    this.totalItems += 1;
    this.totalBytes += bytes;
    return { accepted: true, coalesced: false, droppedTelemetry: false, overflowed: false };
  }

  dequeue(): QueueFrame | undefined {
    const ctrl = this.controlQueue.shift();
    if (ctrl) return this.accountDequeue(ctrl);

    const rel = this.reliableQueue.shift();
    if (rel) return this.accountDequeue(rel);

    const coalKey = this.coalescingMap.keys().next().value;
    if (coalKey !== undefined) {
      const item = this.coalescingMap.get(coalKey)!;
      this.coalescingMap.delete(coalKey);
      return this.accountDequeue(item);
    }

    const telKey = this.telemetryMap.keys().next().value;
    if (telKey !== undefined) {
      const item = this.telemetryMap.get(telKey)!;
      this.telemetryMap.delete(telKey);
      return this.accountDequeue(item);
    }

    return undefined;
  }

  clear(): void {
    this.controlQueue.length = 0;
    this.reliableQueue.length = 0;
    this.coalescingMap.clear();
    this.telemetryMap.clear();
    this.totalItems = 0;
    this.totalBytes = 0;
  }

  private enqueueCoalescing(event: EventEnvelope, bytes: number): EnqueueResult {
    const key = this.coalescingKey(event);
    const existing = this.coalescingMap.get(key);
    if (existing) {
      this.totalBytes = this.totalBytes - existing.bytes + bytes;
      this.coalescingMap.set(key, { kind: 'event', event, reliability: 'invalidation', bytes });
      return { accepted: true, coalesced: true, droppedTelemetry: false, overflowed: false };
    }
    if (this.wouldExceed(1, bytes)) {
      this.evictTelemetry();
    }
    if (this.wouldExceed(1, bytes)) {
      return { accepted: false, coalesced: false, droppedTelemetry: false, overflowed: true };
    }
    this.coalescingMap.set(key, { kind: 'event', event, reliability: 'invalidation', bytes });
    this.totalItems += 1;
    this.totalBytes += bytes;
    return { accepted: true, coalesced: false, droppedTelemetry: false, overflowed: false };
  }

  private enqueueTelemetry(event: EventEnvelope, bytes: number): EnqueueResult {
    const key = this.coalescingKey(event);
    const existing = this.telemetryMap.get(key);
    if (existing) {
      this.totalBytes = this.totalBytes - existing.bytes + bytes;
      this.telemetryMap.set(key, { kind: 'event', event, reliability: 'telemetry', bytes });
      return { accepted: true, coalesced: true, droppedTelemetry: true, overflowed: false };
    }
    if (this.wouldExceed(1, bytes)) {
      return { accepted: false, coalesced: false, droppedTelemetry: true, overflowed: false };
    }
    this.telemetryMap.set(key, { kind: 'event', event, reliability: 'telemetry', bytes });
    this.totalItems += 1;
    this.totalBytes += bytes;
    return { accepted: true, coalesced: false, droppedTelemetry: false, overflowed: false };
  }

  private evictTelemetry(): void {
    for (const item of this.telemetryMap.values()) {
      this.totalItems -= 1;
      this.totalBytes -= item.bytes;
    }
    this.telemetryMap.clear();
  }

  private wouldExceed(addItems: number, addBytes: number): boolean {
    return this.totalItems + addItems > this.maxItems || this.totalBytes + addBytes > this.maxBytes;
  }

  private accountDequeue(item: QueueFrame): QueueFrame {
    this.totalItems = Math.max(0, this.totalItems - 1);
    this.totalBytes = Math.max(0, this.totalBytes - item.bytes);
    return item;
  }
}

export interface RingReadResult {
  gap: boolean;
  lostBytes: number;
  offset: bigint;
  nextOffset: bigint;
  data: Uint8Array;
}

/**
 * Monotonic byte-offset ring buffer for terminal/PTY output streams.
 */
export class ByteRingBuffer {
  private readonly capacity: number;
  private chunks: Array<{ start: bigint; data: Uint8Array }> = [];
  private bufferedBytes = 0;
  private startOffset = 0n;
  private endOffset = 0n;

  constructor(capacityBytes = 4 * 1024 * 1024) {
    this.capacity = Math.max(1024, capacityBytes);
  }

  get baseOffset(): bigint {
    return this.startOffset;
  }

  get headOffset(): bigint {
    return this.endOffset;
  }

  get sizeBytes(): number {
    return this.bufferedBytes;
  }

  append(input: Uint8Array): { offset: bigint; nextOffset: bigint } {
    if (input.byteLength === 0) {
      return { offset: this.endOffset, nextOffset: this.endOffset };
    }
    const offset = this.endOffset;
    const copy = new Uint8Array(input);
    this.chunks.push({ start: offset, data: copy });
    this.bufferedBytes += copy.byteLength;
    this.endOffset += BigInt(copy.byteLength);
    this.trimToCapacity();
    return { offset, nextOffset: this.endOffset };
  }

  readFrom(requestedOffset: bigint, maxBytes = 32 * 1024): RingReadResult {
    if (requestedOffset < this.startOffset) {
      const lostBytes = Number(this.startOffset - requestedOffset);
      return {
        gap: true,
        lostBytes,
        offset: this.startOffset,
        nextOffset: this.startOffset,
        data: new Uint8Array(0),
      };
    }
    if (requestedOffset >= this.endOffset) {
      return {
        gap: false,
        lostBytes: 0,
        offset: requestedOffset,
        nextOffset: requestedOffset,
        data: new Uint8Array(0),
      };
    }

    const slices: Uint8Array[] = [];
    let collected = 0;
    let cursor = requestedOffset;

    for (const chunk of this.chunks) {
      const chunkEnd = chunk.start + BigInt(chunk.data.byteLength);
      if (chunkEnd <= cursor) continue;
      const sliceStart = Number(cursor - chunk.start);
      const available = chunk.data.byteLength - sliceStart;
      const take = Math.min(available, maxBytes - collected);
      slices.push(chunk.data.subarray(sliceStart, sliceStart + take));
      collected += take;
      cursor += BigInt(take);
      if (collected >= maxBytes) break;
    }

    const out = new Uint8Array(collected);
    let pos = 0;
    for (const s of slices) {
      out.set(s, pos);
      pos += s.byteLength;
    }

    return {
      gap: false,
      lostBytes: 0,
      offset: requestedOffset,
      nextOffset: cursor,
      data: out,
    };
  }

  private trimToCapacity(): void {
    while (this.bufferedBytes > this.capacity && this.chunks.length > 0) {
      const oldest = this.chunks[0];
      const overflow = this.bufferedBytes - this.capacity;
      if (oldest.data.byteLength <= overflow) {
        this.chunks.shift();
        this.bufferedBytes -= oldest.data.byteLength;
        this.startOffset = oldest.start + BigInt(oldest.data.byteLength);
      } else {
        oldest.data = oldest.data.subarray(overflow);
        oldest.start += BigInt(overflow);
        this.bufferedBytes -= overflow;
        this.startOffset = oldest.start;
      }
    }
  }
}
