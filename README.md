# AppBus

Embedded TypeScript application communication SDK for Browser + Node.js.

AppBus unifies **Control Plane** (stateless queries & durable commands), **Event Plane** (SSE + cursor + snapshot resync + polling fallback), **Interactive Plane** (dedicated terminal/byte streams with ring buffer & backpressure), and **Execution Plane** (durable Operations with reconciliation) without coupling business operations to UI View/clientId lifecycles.

## Package Exports

- `@nestos/appbus/core` — Browser-safe contracts, runtime schema interface, error codes/severity, request context, retry & idempotency policies, UUID v4 utility (never calls `crypto.randomUUID()`).
- `@nestos/appbus/client` — Browser-safe `createAppBusClient`, query/command executors, `SubscriptionManager`, `DedicatedAppStream`, `ConnectionSupervisor`, `ResyncCoordinator`, `SseParser`, `FetchHttpTransport`, `PollingScheduler`, `FakeTransport`.
- `@nestos/appbus/server` — `AppBusServerRouter`, `EventStreamSession`, `DedicatedStreamSession`, hexagonal ports (`OperationStore`, `EventSourcePort`, `StreamSourcePort`, `Authorizer`), and in-memory reference implementations (`InMemoryOperationStore`, `InMemoryEventHub`, `InMemoryTerminalSource`).

## Core Invariants

1. **Plane & Fault Isolation**: SSE or terminal stream failures never cascade into REST queries/commands or fatal UI aborts.
2. **Safe Retry Only**: Queries retry with Equal Jitter, total deadline, `Retry-After`, and `RetryBudget`. Commands require `Idempotency-Key` (`operationId`) and preserve explicit `outcome: 'unknown'` with Operation reconciliation.
3. **Consistent Resync**: Snapshot + `snapshotCursor` + `streamEpoch` + `revision` prevent version rollback (e.g. `101 -> 100`) and preserve local unsaved drafts.
4. **Bounded Backpressure**: Per-subscriber priority/coalescing queues (`Control > Reliable > Coalescing > Telemetry`) and terminal `ByteRingBuffer` isolate slow consumers.
5. **Non-Replaying Terminal Input**: Dedicated stream input never auto-replays across reconnects or PTY generation changes.

## Commands

```bash
pnpm --filter @nestos/appbus typecheck
pnpm --filter @nestos/appbus test
pnpm --filter @nestos/appbus build
```
