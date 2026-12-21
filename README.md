# llm-job-runtime

[![ci](https://github.com/spaghettigus/llm-job-runtime/actions/workflows/ci.yml/badge.svg)](https://github.com/spaghettigus/llm-job-runtime/actions/workflows/ci.yml)

Clean-room illustration simplified from a production system I built solo.

Dillon Augustus Simmons, Ed.D.

Where to start:

1. [The design and lock order](docs/design.md), covering the tables, the SQL functions and the four invariants.
2. [The specs](spec/ledger-and-dispatch.md) ([gateway spec](spec/gateway.md)) and [the canonical SQL invariants](sql/invariants.sql).
3. [The concurrency hammer](python/src/llm_job_hammer/scenarios.py) and [the broken-on-purpose SQL variants](sql/broken) that prove each guard is tested.

```mermaid
flowchart LR
    R[Request] --> A["admit_job (advisory + org + wallet lock)"]
    A --> Q[(job table)]
    Q --> C["claim_job (SKIP LOCKED + attempt token)"]
    C --> G["ModelGateway (SSE, idle deadline, retry budget, breaker)"]
    G --> U["record_usage (job FOR SHARE)"]
    U --> F["finish_job (settle winning attempt once)"]
    Q --> S["sweep_job (fail expired max-attempt job)"]
```

This repository implements the job admission, credit-hold ledger, streaming model gateway and concurrency test
suite for long-running language-model calls, in PostgreSQL SQL, TypeScript and Python. The rules that protect
shared rows live in seven PostgreSQL functions (`sql/functions.sql`), so every worker process and test client
goes through the same lock order. The gateway (`typescript/`) runs streamed calls on a virtual clock in unit tests
and against a scripted local HTTP provider in worker tests. The hammer (`python/`) opens concurrent PostgreSQL
connections, kills real Node worker processes mid-stream with `SIGKILL`, verifies six intentionally broken SQL
variants fail, and checks PostgreSQL against an in-memory reference model under Hypothesis.

| Part | Language | What it owns |
|---|---|---|
| [`sql/`](sql/functions.sql) | PostgreSQL SQL | Concurrency caps, micro-dollar credit holds and settlement, fenced claims, single-job sweep, canonical invariant query, six broken variants |
| [`typescript/`](typescript/README.md) | TypeScript | Typed `bigint` store client, SSE stream reassembly, idle deadline, per-job retry budget, two-mode circuit breaker, JSONL records, worker CLI |
| [`python/`](python/README.md) | Python | Eight concurrent and fault-injection hammer scenarios, broken-variant gate, Hypothesis stateful model test, contention benchmark |

## The Problem

A job that calls a language model takes seconds to minutes, costs money per call and can fail after work has
already been billed. When several requests arrive for the same user or organisation at once, checking a running-job
cap in application code before inserting lets concurrent requests read the same low count and exceed the cap. When
a worker dies mid-stream or finishes after its lease has expired, a redelivered job can charge the wallet twice or
overwrite a completed result. And when a provider stalls while sending keep-alive pings or returns a burst of HTTP
429 responses, naive timeouts hang forever and retries at two layers multiply.

Every one of those faults has a concrete fix that can be verified under real concurrency. Counting and inserting
inside one `READ COMMITTED` transaction behind a fixed lock order enforces the caps. Holding an upper bound at
admission and settling actual usage once under the job and wallet locks keeps every balance equal to the sum of its
ledger entries. Fencing every write with an attempt number lets a late finisher lose cleanly, and switching off
each guard one at a time proves the test suite actually notices when a lock is missing.

## Why Each Module Exists

### Ledger and dispatch (`sql/functions.sql`, `typescript/src/store.ts`)

Every function acquires locks in one order—member advisory lock, organisation row (`FOR NO KEY UPDATE`), job row
(`FOR UPDATE` or `FOR SHARE`), wallet row (`FOR UPDATE`)—so no two functions can deadlock. `admit_job` checks the
member cap, the organisation cap and the free balance (`balance_micro - held_micro`) before inserting the job and
raising `held_micro` in the same transaction. `record_usage` locks the job row `FOR SHARE` so a usage row cannot
read `state = 'running'`, wait on the foreign-key check while `finish_job` commits, and land as unsettled
(`charged_micro IS NULL`) on a terminal job. `finish_job` charges only the winning attempt's usage up to free
balance plus the job's own hold, absorbs any remainder and any earlier attempt's spend, writes at most one
`'charge'` ledger entry, and ignores stale attempts. `sweep_job` handles one expired out-of-attempts job per
transaction, because sweeping several jobs in one transaction would hold one member's wallet while waiting on their
next job row and deadlock with `finish_job`.

### Model gateway (`typescript/src/gateway.ts`, `sse.ts`, `budget.ts`, `breaker.ts`, `telemetry.ts`)

Server-sent events are reassembled across arbitrary UTF-8 chunk boundaries into the same `ModelResponse` shape a
non-streamed JSON call returns, with integer `costMicro` preserved as `bigint` beyond $2^{53}$. The idle deadline
resets only on non-empty content deltas, never on `: keep-alive` comments or `event: ping` frames, because a
stalled upstream can keep sending keep-alives indefinitely. One `RetryBudget` per job caps total attempts across
every call in the job and honours `Retry-After` only when it fits before the job deadline. The circuit breaker
separates throttling from outages: consecutive 429s open `open_pacing` (callers wait out the cooldown behind one
half-open probe), while consecutive 5xx or stall failures open `open_refusing` (callers fail at once without
spending retry budget). Outcomes that say nothing about service health, such as a call cut by the job's own
deadline or a client 4xx, do not move the breaker and release a half-open probe slot without wedging it. Every
attempt writes one JSONL line, and breaker state changes are emitted on their own lines rather than attached to
call records.

### Concurrency hammer and model test (`python/`)

Unit tests on a single connection cannot prove that a lock is held at the right time. The hammer drives concurrent
PostgreSQL connections behind thread barriers, kills a real Node worker process mid-stream with `SIGKILL`, drives
persistent and transient 429 bursts through a real worker, and runs `sql/invariants.sql` after every round. A
Hypothesis `RuleBasedStateMachine` then applies random sequences of grants, admissions, claims, renewals, usage,
finishes, clock advances and sweeps to both PostgreSQL and an in-memory Python model (`model.py`), asserting
identical return values, wallet balances, full job rows, usage allocations and ledger history after every step.

## Design & Tradeoffs

### Guards on (20 consecutive runs)

Running `just hammer 20` runs all eight scenarios 20 times in a row (160 scenario runs in 67.3 seconds on Apple M5
Max, PostgreSQL 16.13).

| Scenario | What it tests | Passes (20 runs) | Typical time |
|---|---|---:|---:|
| `cap_race` | 16 concurrent connections racing solo-member (cap 3) and 8-member org (cap 4) admissions | 20 / 20 | 0.30 s |
| `last_dollar` | Concurrent `finish_job` (usage > hold) and `admit_job` against a tight wallet | 20 / 20 | 0.40 s |
| `late_usage` | `finish_job` racing 8 concurrent `record_usage` connections on one job | 20 / 20 | 0.36 s |
| `worker_killed` | Real Node worker killed with `SIGKILL` mid-stream; second worker finishes and charges once | 20 / 20 | 0.75 s |
| `late_finisher` | Expired attempt 1 tries to finish after attempt 2 claimed the job | 20 / 20 | 0.08 s |
| `sweep_race` | Three `sweep_job` connections racing `finish_job` on an expired max-attempt job with a second active hold | 20 / 20 | 0.35 s |
| `double_delivery` | Six parallel `record_usage` calls with one `call_id`, then six parallel `finish_job` calls | 20 / 20 | 0.14 s |
| `throttle_storm` | Persistent 429 storm (exact budget cap) and transient 429 burst (`closed → open_pacing → half_open → closed`) | 20 / 20 | 0.74 s |

### Guards off (broken on purpose, 20 consecutive runs)

Each file in `sql/broken/` replaces one function in `sql/functions.sql` with a minimal diff removing a single guard.
`just broken 20` verifies the unbroken baseline passes, installs each broken variant, requires its target scenario to
fail with the matching failure signature, and restores `sql/functions.sql` in a `finally` block (120 / 120 caught in
7.7 seconds).

| Broken variant | Guard removed | Target scenario | Caught (20 runs) | Observed failure |
|---|---|---|---:|---|
| `admit_no_advisory_lock.sql` | Member advisory lock in `admit_job` | `cap_race` | 20 / 20 | Solo cap 3 overshot (15–16 admitted) |
| `admit_no_org_lock.sql` | Org `FOR NO KEY UPDATE` in `admit_job` | `cap_race` | 20 / 20 | Org cap 4 overshot (7–8 admitted) |
| `finish_no_wallet_lock.sql` | Wallet `FOR UPDATE` in `finish_job` | `last_dollar` | 20 / 20 | Stale free balance trips `CHECK (held_micro <= balance_micro)` |
| `usage_no_job_lock.sql` | Job `FOR SHARE` in `record_usage` | `late_usage` | 20 / 20 | Usage rows land with `charged_micro IS NULL` on a succeeded job |
| `finish_no_attempt_check.sql` | `attempt IS DISTINCT FROM p_attempt` in `finish_job` | `late_finisher` | 20 / 20 | Stale attempt 1 returns `ok` and overwrites attempt 2 |
| `sweep_no_recheck.sql` | `FOR UPDATE SKIP LOCKED` in `sweep_job` | `sweep_race` | 20 / 20 | Double hold release (`held_micro` drops below 500 or trips `CHECK >= 0`) |

### Cost of the admission lock under contention

Measured with `just bench` on an Apple M5 Max (18 logical CPUs, macOS 27.0.1, PostgreSQL 16.13, Python 3.14.7),
running 800 `admit_job` transactions per row after connection warm-up so every thread count scans the same table
size.

| Mode | Threads | Ops/sec | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---:|---:|---:|---:|---:|
| `independent` (no shared lock) | 1 | 6,943 | 0.12 | 0.28 | 0.40 |
| `independent` | 4 | 19,021 | 0.18 | 0.35 | 0.41 |
| `independent` | 8 | 16,411 | 0.41 | 0.89 | 1.62 |
| `independent` | 16 | 13,673 | 0.93 | 2.49 | 4.04 |
| `single_member` (shared advisory + wallet lock) | 1 | 7,722 | 0.11 | 0.25 | 0.40 |
| `single_member` | 4 | 7,580 | 0.44 | 0.85 | 2.07 |
| `single_member` | 8 | 9,166 | 0.72 | 1.52 | 4.11 |
| `single_member` | 16 | 8,012 | 1.63 | 3.32 | 10.32 |
| `single_org` (shared org `FOR NO KEY UPDATE`) | 1 | 6,870 | 0.13 | 0.25 | 0.39 |
| `single_org` | 4 | 9,883 | 0.35 | 0.75 | 1.01 |
| `single_org` | 8 | 8,474 | 0.77 | 1.70 | 3.03 |
| `single_org` | 16 | 8,662 | 1.50 | 4.50 | 5.59 |

Under 16 concurrent admissions on one member or one organisation, median admission latency rises from 0.93 ms to
1.50–1.63 ms and throughput settles around 8,000–8,700 admissions per second. Holding the lock for the count and
insert alone is cheap compared to a model call that takes several seconds. Even so, these figures were measured
over local loopback with Python threads and no network round trip, so remote PostgreSQL latency will increase the
serialised lock-hold time in proportion to connection RTT.

### Key tradeoffs

`admit_job`, `finish_job` and `sweep_job` raise under `REPEATABLE READ` or `SERIALIZABLE`, because a snapshot taken
before a lock wait misses jobs or usage rows committed while waiting. Repeating a `call_id` in `record_usage` with
identical `(job_id, attempt, cost_micro)` returns `'duplicate'`, whereas repeating it with a different job, attempt
or cost raises an exception instead of silently dropping spend. Finally, a model call that already ran cannot be
un-run, so when actual usage exceeds `(balance_micro - held_micro) + hold_micro`, `finish_job` charges up to the
available balance and marks the remainder absorbed rather than failing settlement or driving a wallet negative.

## Run the Tests Locally

No API key or external network service is used. With [mise](https://mise.jdx.dev) and PostgreSQL 16 installed (or
with `DATABASE_URL` pointing at a running PostgreSQL 16 database, or `PG_BIN` pointing at PostgreSQL binaries):

```sh
mise install       # fetches pinned Node, pnpm, Python, uv and just from mise.toml
just verify        # TypeScript suite, Python suite, Hypothesis model test, hammer, broken variants
```

Targeted recipes:

```sh
just gateway       # pure virtual-clock gateway unit tests (no PostgreSQL needed)
just typescript    # Prettier, tsc, build, and full TypeScript suite against PostgreSQL
just python        # ruff, mypy --strict, pytest (hammer + broken variants + Hypothesis model test)
just hammer 20     # run all eight hammer scenarios 20 times in a row
just broken 20     # verify all six broken SQL variants fail on 20 consecutive runs
just bench         # measure admission lock contention across 1, 4, 8 and 16 threads
```

Without `mise` or `just`, see [`typescript/README.md`](typescript/README.md) and
[`python/README.md`](python/README.md).

## What Is Intentionally Simplified / Out of Scope

Nothing here is copied from the production codebase; every file was written clean-room from a specification with
round defaults chosen to differ from production.

| Area | This repository | Production system |
|---|---|---|
| Job queue and redelivery | PostgreSQL `job` table with `FOR UPDATE SKIP LOCKED`, leases and attempt fencing tokens (this repository's own stand-in) | Managed external task queue that redelivers jobs when a worker dies; `SKIP LOCKED` is used only in cleanup sweeps |
| Ledger features | Single balance and hold per member, `grant` and `charge` entries | Multi-bucket credit reserves, expiring allowances, refunds and organisation pools |
| Pricing and models | Scripted local HTTP provider with round token/cost fixtures | Real provider APIs, model routing, pricing schedules and plan multipliers |
| Breaker and timeouts | Configurable round defaults (thresholds of 3, 500–1000 ms cooldowns, 5 s idle timeout) | Production-calibrated budgets, cooldowns and deadlines |
| Queue fairness | First-in, first-out (`ORDER BY created_at, id`) | Per-organisation scheduling beyond hard concurrency caps |

The hammer also tests against a single local PostgreSQL instance. It does not simulate primary failover, network
partitions between the worker and PostgreSQL, or split-brain clocks across worker hosts (all SQL lease timestamps
use PostgreSQL's clock).
