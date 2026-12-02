/**
 * Applied cursor tracker and bounded event deduplication window.
 * Only advances applied cursor AFTER event handler execution succeeds.
 */

import { Cursor } from '../core/contracts.js';

export interface CursorState {
  appliedCursor?: Cursor;
  streamEpoch?: string;
}

export class CursorTracker {
  private appliedCursor?: Cursor;
  private streamEpoch?: string;
  private readonly scopeRevisions = new Map<string, number>();
  private readonly seenOrder: string[] = [];
  private readonly seenSet = new Set<string>();
  private readonly maxSeenEvents: number;

  constructor(options: { initialCursor?: Cursor; maxSeenEvents?: number } = {}) {
    this.appliedCursor = options.initialCursor;
    this.maxSeenEvents = options.maxSeenEvents ?? 4096;
  }

  getAppliedCursor(): Cursor | undefined {
    return this.appliedCursor;
  }

  getStreamEpoch(): string | undefined {
    return this.streamEpoch;
  }

  getScopeRevision(scope: string): number {
    return this.scopeRevisions.get(scope) ?? 0;
  }

  hasEpochChanged(nextEpoch: string | undefined): boolean {
    if (!nextEpoch || !this.streamEpoch) return false;
    return this.streamEpoch !== nextEpoch;
  }

  isDuplicate(eventId: string): boolean {
    return this.seenSet.has(eventId);
  }

  markApplied(params: {
    eventId: string;
    cursor: Cursor;
    streamEpoch: string;
    scope: string;
    revision?: number;
  }): void {
    this.appliedCursor = params.cursor;
    this.streamEpoch = params.streamEpoch;
    if (params.revision !== undefined) {
      const current = this.scopeRevisions.get(params.scope) ?? 0;
      if (params.revision > current) {
        this.scopeRevisions.set(params.scope, params.revision);
      }
    }
    this.recordSeen(params.eventId);
  }

  applySnapshotBoundary(params: {
    scope: string;
    revision: number;
    streamEpoch: string;
    snapshotCursor: Cursor;
  }): void {
    this.streamEpoch = params.streamEpoch;
    this.appliedCursor = params.snapshotCursor;
    const current = this.scopeRevisions.get(params.scope) ?? 0;
    if (params.revision > current) {
      this.scopeRevisions.set(params.scope, params.revision);
    }
  }

  private recordSeen(eventId: string): void {
    if (this.seenSet.has(eventId)) return;
    this.seenSet.add(eventId);
    this.seenOrder.push(eventId);
    while (this.seenOrder.length > this.maxSeenEvents) {
      const evicted = this.seenOrder.shift();
      if (evicted !== undefined) {
        this.seenSet.delete(evicted);
      }
    }
  }
}
