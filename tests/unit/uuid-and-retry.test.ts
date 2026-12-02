import { describe, expect, it, vi } from 'vitest';
import {
  BusError,
  computeEqualJitterDelayMs,
  createUuidV4,
  executeWithRetry,
  RetryBudget,
} from '../../src/index.js';

const UUID_V4_REGEX = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;

describe('createUuidV4', () => {
  it('generates valid RFC 4122 v4 UUIDs without calling crypto.randomUUID', () => {
    const id1 = createUuidV4();
    const id2 = createUuidV4();
    expect(id1).toMatch(UUID_V4_REGEX);
    expect(id2).toMatch(UUID_V4_REGEX);
    expect(id1).not.toBe(id2);
  });

  it('works when crypto.randomUUID is missing or throws', () => {
    const originalCrypto = globalThis.crypto;
    Object.defineProperty(globalThis, 'crypto', {
      configurable: true,
      value: {
        getRandomValues: (arr: Uint8Array) => {
          for (let i = 0; i < arr.length; i++) arr[i] = (i * 17 + 3) & 0xff;
          return arr;
        },
        randomUUID: () => {
          throw new Error('randomUUID not allowed on insecure HTTP origin');
        },
      },
    });
    try {
      expect(createUuidV4()).toMatch(UUID_V4_REGEX);
    } finally {
      Object.defineProperty(globalThis, 'crypto', { configurable: true, value: originalCrypto });
    }
  });

  it('falls back cleanly when crypto.getRandomValues throws', () => {
    const originalCrypto = globalThis.crypto;
    Object.defineProperty(globalThis, 'crypto', {
      configurable: true,
      value: {
        getRandomValues: () => {
          throw new Error('QuotaExceededError');
        },
      },
    });
    try {
      expect(createUuidV4()).toMatch(UUID_V4_REGEX);
    } finally {
      Object.defineProperty(globalThis, 'crypto', { configurable: true, value: originalCrypto });
    }
  });
});

describe('Equal Jitter & Retry execution', () => {
  it('computes Equal Jitter within [cap/2, cap]', () => {
    expect(computeEqualJitterDelayMs({ attempt: 0, baseMs: 1000, maxMs: 15000, random: () => 0 })).toBe(500);
    expect(computeEqualJitterDelayMs({ attempt: 0, baseMs: 1000, maxMs: 15000, random: () => 1 })).toBe(1000);
    expect(computeEqualJitterDelayMs({ attempt: 4, baseMs: 1000, maxMs: 15000, random: () => 0 })).toBe(7500);
    expect(computeEqualJitterDelayMs({ attempt: 4, baseMs: 1000, maxMs: 15000, random: () => 1 })).toBe(15000);
  });

  it('respects Retry-After and stops when Retry-After exceeds deadline', async () => {
    let nowMs = 1000;
    const sleeps: number[] = [];
    const fn = vi
      .fn<() => Promise<string>>()
      .mockRejectedValueOnce(new BusError({ code: 'RATE_LIMITED', message: '429', retryAfterMs: 400 }))
      .mockResolvedValueOnce('ok');

    const res = await executeWithRetry(fn, {
      kind: 'query',
      deadlineMs: 2000,
      now: () => nowMs,
      sleep: async (ms) => {
        sleeps.push(ms);
        nowMs += ms;
      },
    });
    expect(res).toBe('ok');
    expect(sleeps).toEqual([400]);

    const fnTooLong = vi.fn().mockRejectedValue(
      new BusError({ code: 'RATE_LIMITED', message: '429', retryAfterMs: 5000 }),
    );
    await expect(
      executeWithRetry(fnTooLong, {
        kind: 'query',
        deadlineMs: 1000,
        now: () => nowMs,
        sleep: async () => {},
      }),
    ).rejects.toMatchObject({ code: 'RATE_LIMITED' });
    expect(fnTooLong).toHaveBeenCalledTimes(1);
  });

  it('never retries AUTH_REQUIRED, CONFLICT, INVALID_ARGUMENT, or unbacked L2 commands', async () => {
    for (const code of ['AUTH_REQUIRED', 'FORBIDDEN', 'CONFLICT', 'INVALID_ARGUMENT'] as const) {
      const fn = vi.fn().mockRejectedValue(new BusError({ code, message: code }));
      await expect(
        executeWithRetry(fn, { kind: 'query', sleep: async () => {} }),
      ).rejects.toMatchObject({ code });
      expect(fn).toHaveBeenCalledTimes(1);
    }

    const cmdFn = vi.fn().mockRejectedValue(new BusError({ code: 'CONNECTION_LOST', message: 'lost' }));
    await expect(
      executeWithRetry(cmdFn, {
        kind: 'command',
        idempotency: 'L2_RECORD',
        durableIdempotencyReady: false,
        sleep: async () => {},
      }),
    ).rejects.toMatchObject({ code: 'CONNECTION_LOST' });
    expect(cmdFn).toHaveBeenCalledTimes(1);
  });

  it('enforces RetryBudget cap', async () => {
    const budget = new RetryBudget({ maxRetriesPerWindow: 1, windowMs: 10_000 });
    const fn = vi.fn().mockRejectedValue(new BusError({ code: 'UNAVAILABLE', message: '503' }));
    await expect(
      executeWithRetry(fn, { kind: 'query', budget, sleep: async () => {} }),
    ).rejects.toMatchObject({ code: 'UNAVAILABLE' });
    // Initial attempt + 1 retry allowed by budget.
    expect(fn).toHaveBeenCalledTimes(2);
  });
});
