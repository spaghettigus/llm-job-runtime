# Model Gateway Specification

This document specifies the TypeScript streaming gateway, retry budget, two-mode circuit breaker,
JSONL telemetry records, scripted local provider, and worker runner for `llm-job-runtime`.

## 1. Clock Abstraction

All timers and timestamps go through a `Clock` interface so unit tests run deterministically on a
`VirtualClock` with zero wall-clock sleeps, while the worker uses `RealClock`:

```ts
export interface TimerHandle {
  cancel(): void;
}

export interface Clock {
  now(): number; // epoch ms
  setTimeout(fn: () => void, ms: number): TimerHandle;
  sleep(ms: number, signal?: AbortSignal): Promise<void>;
}
```

## 2. Streaming Protocol and SSE Reassembly

The gateway supports both non-streamed JSON responses (`application/json`) and Server-Sent Events
(`text/event-stream`). Both produce the same `ModelResponse`:

```ts
export interface ModelResponse {
  text: string;
  inputTokens: number;
  outputTokens: number;
  costMicro: bigint;
  finishReason: 'stop' | 'length';
}
```

### SSE Events

The SSE parser accepts arbitrary chunk boundaries (including multi-byte UTF-8 sequences split across
chunks and `\r\n` or `\n` line endings):

- Comment lines (`: ...`) and `event: ping` / `event: keepalive`: **keep-alive frames**. They do
  NOT reset the idle deadline and do NOT count as first content.
- `event: content_delta`, data `{"text": "<string>"}`: appends `text` to the reply. If `text.length > 0`,
  this counts as meaningful content: it resets the idle deadline and, if first, records `ttfcMs`.
- `event: usage`, data `{"inputTokens": <int>, "outputTokens": <int>, "costMicro": <int|string>}`:
  records token counts and cost (parsed as `bigint`).
- `event: done`, data `{"finishReason": "stop" | "length"}`: ends the stream normally.
- `event: error`, data `{"code": "<string>", "message": "<string>", "retryable": <bool>}`:
  ends the stream with a provider error (`server_error` if retryable, `client_error` if not).
- EOF before `event: done`: ends the stream with retryable error class `stream_truncated`.

## 3. Idle Deadline

- Configured per gateway (`idleTimeoutMs`, default `5000`).
- Armed when each provider attempt starts.
- Reset ONLY when meaningful content arrives (`content_delta` with non-empty `text`). Keep-alive
  comments (`: ping`) and `event: ping` MUST NOT reset the timer.
- If the timer fires before the stream completes, the attempt's `AbortController` is aborted and the
  attempt fails with outcome `idle_timeout` (retryable; counts as a server failure for the breaker).

## 4. Per-Job Retry Budget

A single `RetryBudget` instance is shared across all calls of one job attempt:

```ts
export interface RetryBudgetConfig {
  maxAttempts: number; // total provider attempts allowed across the job (>= 1)
  jobDeadlineMs?: number; // absolute clock.now() cutoff for the job (optional)
  baseBackoffMs?: number; // default 100
  maxBackoffMs?: number; // default 2000
  jitter?: (delayMs: number) => number; // default identity (deterministic)
}
```

- Every provider attempt consumes 1 unit from `maxAttempts`. No nested layer may bypass the budget.
- When a retryable error occurs:
  - If `attemptsUsed >= maxAttempts`, fail immediately (no further wait).
  - Compute delay:
    - If the response supplied `retryAfterMs` (from HTTP `Retry-After` header in seconds or HTTP
      date), use `retryAfterMs`.
    - Otherwise use `jitter(min(maxBackoffMs, baseBackoffMs * 2^(consecutiveFailures - 1)))`.
  - If `jobDeadlineMs` is set and `clock.now() + delayMs >= jobDeadlineMs`, fail immediately with
    `job_deadline` (without waiting and without moving the breaker).
  - Wait `delayMs` via `clock.sleep(delayMs, signal)`.

## 5. Two-Mode Circuit Breaker

States: `closed`, `open_pacing`, `open_refusing`, `half_open`.

Defaults (round values):
- `throttleThreshold = 3` consecutive `rate_limited` outcomes to open `open_pacing`.
- `errorThreshold = 3` consecutive server failures (`server_error`, `stream_truncated`,
  `idle_timeout`) to open `open_refusing`.
- `pacingCooldownMs = 500`
- `refusingCooldownMs = 1000`

### Transitions and Admission

- **`closed`**:
  - Allows callers immediately.
  - `ok`: resets consecutive throttle and server-error counters to 0.
  - `rate_limited`: increments throttle counter (resets server-error counter). At
    `throttleThreshold`, transitions `closed -> open_pacing` with `openUntil = now + pacingCooldownMs`.
  - `server_failure`: increments server-error counter (resets throttle counter). At
    `errorThreshold`, transitions `closed -> open_refusing` with `openUntil = now + refusingCooldownMs`.
  - `neutral` (`job_deadline`, `aborted`, `client_error`): changes no counters and no state.
- **`open_refusing`**:
  - While `now < openUntil`: rejects callers immediately with `breaker_refused` (no provider call,
    no retry budget consumed).
  - Once `now >= openUntil`: transitions `open_refusing -> half_open` (remembering prior mode
    `refusing`) and admits the first caller as the single probe.
- **`open_pacing`**:
  - While `now < openUntil`: callers wait until `openUntil`. If `jobDeadlineMs` is set and
    `openUntil >= jobDeadlineMs`, fail immediately with `job_deadline` (neutral to breaker).
  - Once `now >= openUntil`: transitions `open_pacing -> half_open` (remembering prior mode
    `pacing`) and admits ONE caller as the single probe. Other waiting callers stay queued until
    the probe settles (still subject to their own `jobDeadlineMs` / `AbortSignal`).
- **`half_open`**:
  - At most one probe is in flight at a time.
  - Concurrent callers: if entered from `open_pacing`, wait for the probe result (subject to
    `jobDeadlineMs` / `AbortSignal`); if entered from `open_refusing`, fail immediately with
    `breaker_refused`.
  - Probe completes:
    - `ok`: transitions `half_open -> closed`, resets counters, wakes waiting callers.
    - `rate_limited`: transitions `half_open -> open_pacing` with fresh `openUntil = now + pacingCooldownMs`.
    - `server_failure`: transitions `half_open -> open_refusing` with fresh `openUntil = now + refusingCooldownMs`.
    - `neutral` (`job_deadline`, `aborted`, `client_error`): does NOT count as success or failure;
      releases the probe slot and returns to `open_pacing` or `open_refusing` (matching prior mode)
      with `openUntil = now`, waking the next waiter to probe immediately so the breaker cannot
      wedge.

Every state transition emits a `breaker_transition` JSONL event.

## 6. JSONL Records

Records are emitted through a `RecordSink` (`write(line: string): void`, plus a file/stream sink
implementation) as one JSON object per line:

### Call Attempt Record
```json
{
  "type": "call_attempt",
  "tsMs": 1000,
  "jobId": "42",
  "callId": "job-42-a1-c1",
  "attempt": 1,
  "latencyMs": 120,
  "ttfcMs": 35,
  "inputTokens": 100,
  "outputTokens": 40,
  "costMicro": 2500,
  "outcome": "ok"
}
```

Valid `outcome` values:
`ok`, `rate_limited`, `server_error`, `stream_truncated`, `idle_timeout`, `client_error`,
`job_deadline`, `aborted`, `breaker_refused`.

Note: `costMicro` is serialized as an integer JSON number (or exact integer in JSON) and `breaker`
state is NEVER a field on `call_attempt`.

### Breaker Transition Record
```json
{
  "type": "breaker_transition",
  "tsMs": 1050,
  "from": "closed",
  "to": "open_pacing",
  "reason": "rate_limited"
}
```

## 7. Wire Contract, Scripted Local Provider, and Worker CLI

### HTTP Wire Contract (`POST <providerUrl>/v1/generate`)

- Request headers: `content-type: application/json`, plus `accept: text/event-stream` (streaming)
  or `accept: application/json` (non-streaming).
- Request body: `{"jobId": "<string>", "attempt": <int>, "callId": "<string>", "prompt": "<string>"}`.
- Responses:
  - `200` `text/event-stream`: SSE stream per §2.
  - `200` `application/json`: `{"text": "<string>", "inputTokens": <int>, "outputTokens": <int>, "costMicro": <int>, "finishReason": "stop" | "length"}`.
  - `429`: rate-limited, optional `Retry-After` header (integer seconds or HTTP-date).
  - `5xx`: retryable `server_error`.
  - Other `4xx`: non-retryable `client_error`.

### Scripted Local Provider and Worker CLI

- `ScriptedProvider` (`src/provider.ts`): an HTTP server (binding `127.0.0.1:0` by default) speaking
  the wire contract above, driven by a queue or handler of scripted outcomes:
  - Normal streamed reply (configurable chunks, inter-chunk delay, tokens, cost).
  - Non-streamed JSON reply.
  - Stalled stream emitting periodic `: keep-alive` comments and never finishing.
  - HTTP 429 with optional `Retry-After` header.
  - HTTP 500/503 server error or mid-stream truncation.
  - Tracks total requests received and supports a callback/hook when a stream begins (so tests can
    send `SIGKILL` to a worker mid-stream).
- `Worker` (`src/worker.ts`) and CLI entry point (`src/worker-cli.ts`, built to `dist/worker-cli.js`):
  - CLI options:
    - `--database-url <url>` (defaults to `DATABASE_URL`)
    - `--provider-url <url>` (required)
    - `--lease-ms <int>` (default `3000`)
    - `--idle-timeout-ms <int>` (default `5000`)
    - `--max-attempts-per-job <int>` (retry budget `maxAttempts`, default `4`)
    - `--job-timeout-ms <int>` (optional per-job deadline)
    - `--throttle-threshold <int>` (default `3`)
    - `--error-threshold <int>` (default `3`)
    - `--pacing-cooldown-ms <int>` (default `500`)
    - `--refusing-cooldown-ms <int>` (default `1000`)
    - `--base-backoff-ms <int>` (default `50`)
    - `--max-backoff-ms <int>` (default `500`)
    - `--poll-ms <int>` (default `25`)
    - `--concurrency <int>` (concurrent jobs inside one worker process sharing the circuit breaker, default `1`)
    - `--exit-when-idle` (exit 0 when `claimJob` returns `null` and no in-flight jobs remain)
    - `--log <path>` (append JSONL records to file; defaults to stdout)
  - Loops claiming jobs via `RuntimeStore.claimJob(leaseMs)`.
  - Runs a lease renewal timer (`Math.max(10, Math.floor(leaseMs / 3))`); if `renewLease` returns
    `stale`, aborts the active gateway call immediately.
  - Calls the model through `ModelGateway` with a per-job `RetryBudget` and shared `CircuitBreaker`.
  - Records usage via `RuntimeStore.recordUsage` on every call attempt that returns a `costMicro`
    (using deterministic `callId = job-${jobId}-a${attempt}-c${callIndex}`).
  - Finishes the job via `RuntimeStore.finishJob`.
  - Exits cleanly on `SIGTERM`/`SIGINT` once in-flight cleanup finishes.
