/**
 * Polling fallback scheduler with visibility gating and in-flight deduplication.
 * Shares the same opaque cursor semantics as SSE to avoid duplicate consumption on switch.
 */

export interface PollingSchedulerOptions {
  intervalMs?: number;
  pollOnce: (signal: AbortSignal) => Promise<void>;
  isVisible?: () => boolean;
  onError?: (err: unknown) => void;
}

export class PollingScheduler {
  private timer: ReturnType<typeof setTimeout> | null = null;
  private inflight: Promise<void> | null = null;
  private controller: AbortController | null = null;
  private running = false;
  private readonly intervalMs: number;
  private readonly isVisible: () => boolean;

  constructor(private readonly options: PollingSchedulerOptions) {
    this.intervalMs = options.intervalMs ?? 10_000;
    this.isVisible = options.isVisible ?? (() => true);
  }

  isRunning(): boolean {
    return this.running;
  }

  start(): void {
    if (this.running) return;
    this.running = true;
    this.controller = new AbortController();
    void this.tick();
  }

  triggerImmediate(): void {
    if (!this.running) return;
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    void this.tick();
  }

  stop(): void {
    this.running = false;
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    if (this.controller) {
      this.controller.abort();
      this.controller = null;
    }
  }

  private async tick(): Promise<void> {
    if (!this.running || this.inflight) return;

    if (!this.isVisible()) {
      this.scheduleNext();
      return;
    }

    const signal = this.controller?.signal;
    if (!signal || signal.aborted) return;

    const run = this.options
      .pollOnce(signal)
      .catch((err) => {
        if (!signal.aborted) {
          this.options.onError?.(err);
        }
      })
      .finally(() => {
        if (this.inflight === run) {
          this.inflight = null;
        }
        if (this.running) {
          this.scheduleNext();
        }
      });

    this.inflight = run;
    await run;
  }

  private scheduleNext(): void {
    if (!this.running || this.timer) return;
    this.timer = setTimeout(() => {
      this.timer = null;
      void this.tick();
    }, this.intervalMs);
  }
}
