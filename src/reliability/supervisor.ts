/**
 * Unified per-channel connection state machine (Transport Supervisor).
 * Enforces single-flight reconnects, generation fencing, stable-run backoff reset,
 * heartbeat liveness detection, and automatic polling fallback/recovery.
 */

import { BusError } from '../core/errors.js';
import { computeEqualJitterDelayMs } from './retry.js';

export type ConnectionState =
  | 'Idle'
  | 'Connecting'
  | 'CatchingUp'
  | 'Live'
  | 'Degraded'
  | 'Backoff'
  | 'Polling'
  | 'AuthRequired'
  | 'Closed';

export interface SupervisorConfig {
  heartbeatTimeoutMs?: number;
  baseBackoffMs?: number;
  maxBackoffMs?: number;
  stableResetMs?: number;
  failuresBeforePolling?: number;
  disconnectWindowMs?: number;
  pollingCooldownMs?: number;
  now?: () => number;
  random?: () => number;
}

export interface SupervisorHooks {
  connect(generation: number, signal: AbortSignal): Promise<void>;
  probeHttp?(): Promise<boolean>;
  startPolling?(generation: number): void;
  stopPolling?(): void;
  onStateChange?(next: ConnectionState, prev: ConnectionState, reason?: string): void;
}

export class ConnectionSupervisor {
  private state: ConnectionState = 'Idle';
  private generation = 0;
  private attempt = 0;
  private consecutiveFailures = 0;
  private recentDisconnects: number[] = [];
  private activeAbort: AbortController | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private heartbeatTimer: ReturnType<typeof setTimeout> | null = null;
  private stableTimer: ReturnType<typeof setTimeout> | null = null;
  private cooldownTimer: ReturnType<typeof setTimeout> | null = null;
  private connecting = false;

  private readonly heartbeatTimeoutMs: number;
  private readonly baseBackoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly stableResetMs: number;
  private readonly failuresBeforePolling: number;
  private readonly disconnectWindowMs: number;
  private readonly pollingCooldownMs: number;
  private readonly now: () => number;
  private readonly random: () => number;

  constructor(
    private readonly hooks: SupervisorHooks,
    config: SupervisorConfig = {},
  ) {
    this.heartbeatTimeoutMs = config.heartbeatTimeoutMs ?? 60_000;
    this.baseBackoffMs = config.baseBackoffMs ?? 1000;
    this.maxBackoffMs = config.maxBackoffMs ?? 15_000;
    this.stableResetMs = config.stableResetMs ?? 30_000;
    this.failuresBeforePolling = config.failuresBeforePolling ?? 3;
    this.disconnectWindowMs = config.disconnectWindowMs ?? 60_000;
    this.pollingCooldownMs = config.pollingCooldownMs ?? 60_000;
    this.now = config.now ?? Date.now;
    this.random = config.random ?? Math.random;
  }

  getState(): ConnectionState {
    return this.state;
  }

  getGeneration(): number {
    return this.generation;
  }

  isCurrentGeneration(gen: number): boolean {
    return gen === this.generation && this.state !== 'Closed';
  }

  start(): void {
    if (this.state === 'Closed') return;
    if (this.state === 'Idle' || this.state === 'Backoff' || this.state === 'Degraded') {
      void this.connectOnce('start');
    }
  }

  markCatchingUp(gen: number): void {
    if (!this.isCurrentGeneration(gen)) return;
    this.transition('CatchingUp', 'connected');
    this.resetHeartbeatTimer(gen);
  }

  markLive(gen: number): void {
    if (!this.isCurrentGeneration(gen)) return;
    this.transition('Live', 'synced');
    this.resetHeartbeatTimer(gen);
    this.scheduleStableReset(gen);
  }

  recordActivity(gen: number): void {
    if (!this.isCurrentGeneration(gen)) return;
    this.resetHeartbeatTimer(gen);
  }

  reportDisconnect(gen: number, error?: BusError | Error): void {
    if (!this.isCurrentGeneration(gen)) return;
    this.clearConnectionTimers();
    this.abortActive();
    this.connecting = false;

    if (error instanceof BusError && (error.code === 'AUTH_REQUIRED' || error.code === 'FORBIDDEN')) {
      this.transition('AuthRequired', error.code);
      return;
    }

    this.consecutiveFailures += 1;
    this.recordDisconnectTimestamp();
    this.transition('Degraded', error?.message ?? 'disconnected');
    void this.handleDegraded();
  }

  notifyAuthRestored(): void {
    if (this.state !== 'AuthRequired') return;
    this.attempt = 0;
    this.consecutiveFailures = 0;
    void this.connectOnce('auth_restored');
  }

  triggerProbe(): void {
    if (this.state === 'Closed' || this.state === 'AuthRequired' || this.state === 'Live') return;
    if (this.state === 'Backoff' || this.state === 'Polling') {
      this.clearAllTimers();
      this.hooks.stopPolling?.();
      void this.connectOnce('probe');
    }
  }

  close(): void {
    if (this.state === 'Closed') return;
    this.generation += 1;
    this.connecting = false;
    this.clearAllTimers();
    this.abortActive();
    this.hooks.stopPolling?.();
    this.transition('Closed', 'explicit_close');
  }

  private async connectOnce(reason: string): Promise<void> {
    if (this.state === 'Closed' || this.connecting) return;
    this.connecting = true;
    this.clearAllTimers();
    this.hooks.stopPolling?.();
    this.abortActive();

    const gen = ++this.generation;
    const controller = new AbortController();
    this.activeAbort = controller;
    this.transition('Connecting', reason);

    try {
      await this.hooks.connect(gen, controller.signal);
    } catch (err) {
      if (this.isCurrentGeneration(gen)) {
        this.reportDisconnect(gen, err instanceof Error ? err : new Error(String(err)));
      }
    } finally {
      if (gen === this.generation) {
        this.connecting = false;
      }
    }
  }

  private isClosed(): boolean {
    return this.state === 'Closed';
  }

  private async handleDegraded(): Promise<void> {
    if (this.isClosed()) return;
    const shouldFallback =
      this.hooks.startPolling !== undefined &&
      (this.consecutiveFailures >= this.failuresBeforePolling ||
        this.recentDisconnects.length >= this.failuresBeforePolling);

    if (shouldFallback && this.hooks.probeHttp) {
      const httpReachable = await this.safeProbeHttp();
      if (this.isClosed()) return;
      if (httpReachable) {
        this.enterPolling();
        return;
      }
    }
    this.scheduleBackoff();
  }

  private async safeProbeHttp(): Promise<boolean> {
    try {
      return (await this.hooks.probeHttp?.()) === true;
    } catch {
      return false;
    }
  }

  private enterPolling(): void {
    const gen = ++this.generation;
    this.transition('Polling', 'sustained_stream_failure');
    this.hooks.startPolling?.(gen);
    this.cooldownTimer = setTimeout(() => {
      if (this.state === 'Polling') {
        this.hooks.stopPolling?.();
        void this.connectOnce('polling_cooldown_probe');
      }
    }, this.pollingCooldownMs);
  }

  private scheduleBackoff(): void {
    if (this.state === 'Closed') return;
    const delayMs = computeEqualJitterDelayMs({
      attempt: this.attempt,
      baseMs: this.baseBackoffMs,
      maxMs: this.maxBackoffMs,
      random: this.random,
    });
    this.attempt += 1;
    this.transition('Backoff', `retry_in_${delayMs}ms`);
    this.reconnectTimer = setTimeout(() => {
      void this.connectOnce('backoff_elapsed');
    }, delayMs);
  }

  private resetHeartbeatTimer(gen: number): void {
    if (this.heartbeatTimer) clearTimeout(this.heartbeatTimer);
    this.heartbeatTimer = setTimeout(() => {
      if (this.isCurrentGeneration(gen)) {
        this.reportDisconnect(gen, new BusError({ code: 'CONNECTION_LOST', message: 'Heartbeat timeout' }));
      }
    }, this.heartbeatTimeoutMs);
  }

  private scheduleStableReset(gen: number): void {
    if (this.stableTimer) clearTimeout(this.stableTimer);
    this.stableTimer = setTimeout(() => {
      if (this.isCurrentGeneration(gen) && this.state === 'Live') {
        this.attempt = 0;
        this.consecutiveFailures = 0;
        this.recentDisconnects = [];
      }
    }, this.stableResetMs);
  }

  private recordDisconnectTimestamp(): void {
    const now = this.now();
    this.recentDisconnects.push(now);
    const cutoff = now - this.disconnectWindowMs;
    while (this.recentDisconnects.length > 0 && this.recentDisconnects[0] < cutoff) {
      this.recentDisconnects.shift();
    }
  }

  private abortActive(): void {
    if (this.activeAbort) {
      this.activeAbort.abort();
      this.activeAbort = null;
    }
  }

  private clearConnectionTimers(): void {
    if (this.heartbeatTimer) {
      clearTimeout(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
    if (this.stableTimer) {
      clearTimeout(this.stableTimer);
      this.stableTimer = null;
    }
  }

  private clearAllTimers(): void {
    this.clearConnectionTimers();
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.cooldownTimer) {
      clearTimeout(this.cooldownTimer);
      this.cooldownTimer = null;
    }
  }

  private transition(next: ConnectionState, reason?: string): void {
    const prev = this.state;
    if (prev === next) return;
    this.state = next;
    this.hooks.onStateChange?.(next, prev, reason);
  }
}
