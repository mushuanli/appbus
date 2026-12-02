/**
 * Snapshot + Event Resync Coordinator.
 * Prevents version rollback (e.g., 101 -> 100) during concurrent snapshot fetches,
 * buffers incoming events with bounded capacity, and preserves local unsaved drafts.
 */

import { EventEnvelope, ResyncFrame, Snapshot } from '../core/contracts.js';
import { BusError } from '../core/errors.js';
import { CursorTracker } from './cursor.js';

export type ResyncState = 'NORMAL' | 'RESYNCING' | 'DEGRADED';

export interface ResyncCoordinatorOptions<T = unknown> {
  scope: string;
  cursorTracker: CursorTracker;
  fetchSnapshot: (scope: string) => Promise<Snapshot<T>>;
  applySnapshot: (snapshot: Snapshot<T>) => void | Promise<void>;
  applyEvent: (event: EventEnvelope) => void | Promise<void>;
  maxBufferSize?: number;
  maxResyncLoops?: number;
  compareCursor?: (a: string, b: string) => number;
}

function defaultCompareCursor(a: string, b: string): number {
  const numA = Number(a);
  const numB = Number(b);
  if (Number.isFinite(numA) && Number.isFinite(numB)) {
    return numA - numB;
  }
  return a.localeCompare(b);
}

export class ResyncCoordinator<T = unknown> {
  private state: ResyncState = 'NORMAL';
  private buffer: EventEnvelope[] = [];
  private bufferOverflowed = false;
  private resyncPromise: Promise<void> | null = null;
  private readonly maxBufferSize: number;
  private readonly maxResyncLoops: number;
  private readonly compareCursor: (a: string, b: string) => number;

  constructor(private readonly options: ResyncCoordinatorOptions<T>) {
    this.maxBufferSize = options.maxBufferSize ?? 256;
    this.maxResyncLoops = options.maxResyncLoops ?? 3;
    this.compareCursor = options.compareCursor ?? defaultCompareCursor;
  }

  getState(): ResyncState {
    return this.state;
  }

  async ingestEvent(event: EventEnvelope): Promise<void> {
    if (this.options.cursorTracker.isDuplicate(event.eventId)) {
      return;
    }
    if (this.options.cursorTracker.hasEpochChanged(event.streamEpoch)) {
      await this.triggerResync({
        type: 'resync',
        reason: 'epoch_changed',
        scopes: [this.options.scope],
        streamEpoch: event.streamEpoch,
      });
      return;
    }

    if (this.state === 'RESYNCING') {
      this.pushToBuffer(event);
      return;
    }

    const currentRevision = this.options.cursorTracker.getScopeRevision(event.scope);
    if (event.revision !== undefined && event.revision <= currentRevision) {
      return;
    }

    await this.options.applyEvent(event);
    this.options.cursorTracker.markApplied({
      eventId: event.eventId,
      cursor: event.cursor,
      streamEpoch: event.streamEpoch,
      scope: event.scope,
      revision: event.revision,
    });
  }

  triggerResync(_frame?: ResyncFrame): Promise<void> {
    if (this.resyncPromise) {
      return this.resyncPromise;
    }
    this.resyncPromise = this.runResyncLoop().finally(() => {
      this.resyncPromise = null;
    });
    return this.resyncPromise;
  }

  private pushToBuffer(event: EventEnvelope): void {
    if (this.buffer.length >= this.maxBufferSize) {
      this.bufferOverflowed = true;
      return;
    }
    this.buffer.push(event);
  }

  private async runResyncLoop(): Promise<void> {
    this.state = 'RESYNCING';

    for (let attempt = 1; attempt <= this.maxResyncLoops; attempt++) {
      this.buffer = [];
      this.bufferOverflowed = false;

      const snapshot = await this.options.fetchSnapshot(this.options.scope);
      const currentRevision = this.options.cursorTracker.getScopeRevision(this.options.scope);
      const sameEpoch =
        !this.options.cursorTracker.getStreamEpoch() ||
        this.options.cursorTracker.getStreamEpoch() === snapshot.streamEpoch;

      // Never allow an older snapshot in the same epoch to roll back newer state.
      if (!sameEpoch || snapshot.revision >= currentRevision) {
        await this.options.applySnapshot(snapshot);
        this.options.cursorTracker.applySnapshotBoundary({
          scope: this.options.scope,
          revision: snapshot.revision,
          streamEpoch: snapshot.streamEpoch,
          snapshotCursor: snapshot.snapshotCursor,
        });
      }

      if (this.bufferOverflowed) {
        continue;
      }

      await this.drainBufferAfterSnapshot(snapshot);
      if (!this.bufferOverflowed) {
        this.state = 'NORMAL';
        return;
      }
    }

    this.state = 'DEGRADED';
    throw new BusError({
      code: 'BACKPRESSURE_OVERFLOW',
      message: `Resync exceeded max loop limit (${this.maxResyncLoops}) for scope ${this.options.scope}`,
    });
  }

  private async drainBufferAfterSnapshot(snapshot: Snapshot<T>): Promise<void> {
    while (this.buffer.length > 0 && !this.bufferOverflowed) {
      const event = this.buffer.shift()!;
      if (this.options.cursorTracker.isDuplicate(event.eventId)) continue;
      if (event.streamEpoch !== snapshot.streamEpoch) {
        this.bufferOverflowed = true;
        return;
      }
      if (this.compareCursor(event.cursor, snapshot.snapshotCursor) <= 0) {
        continue;
      }
      if (event.revision !== undefined && event.revision <= snapshot.revision) {
        continue;
      }

      await this.options.applyEvent(event);
      this.options.cursorTracker.markApplied({
        eventId: event.eventId,
        cursor: event.cursor,
        streamEpoch: event.streamEpoch,
        scope: event.scope,
        revision: event.revision,
      });
    }
  }
}
