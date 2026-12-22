# llm-job-runtime

[![ci](https://github.com/spaghettigus/llm-job-runtime/actions/workflows/ci.yml/badge.svg)](https://github.com/spaghettigus/llm-job-runtime/actions/workflows/ci.yml)

Take one lock out of this code and a limit of 3 jobs lets in 15 or 16. I know because the repo keeps six broken
copies of its own SQL functions, each missing one guard, and CI fails unless the tests catch every one.

It covers the unglamorous side of calling a language model, like not charging someone twice because a worker died
halfway through the job.

Clean-room illustration simplified from a production system I built solo ([RPGLMS](https://rpglms.com/engineering/)).
AI coding agents wrote most of the code and docs, working under my rules and from plans I approved. The broken copies
are there because a passing test doesn't prove much until it has failed once.

Dillon Augustus Simmons, Ed.D.

Where to start:

1. [What broke with each guard removed](#guards-off-broken-on-purpose-20-consecutive-runs), and [the six broken
   copies](sql/broken). Every [`ci` run](https://github.com/spaghettigus/llm-job-runtime/actions/workflows/ci.yml)
   posts fresh results in its Job Summary.
2. [The design](docs/design.md): the tables, the lock order and the four things that have to stay true.
3. The specs for the [ledger](spec/ledger-and-dispatch.md) and the [gateway](spec/gateway.md).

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

The rules that protect shared rows live in seven PostgreSQL functions, so the workers and the hammer all go through the
same locks in the same order. The gateway streams the model's reply and gives up when it stalls. The hammer opens a lot of
connections at once, kills real Node workers mid-stream with `SIGKILL`, and checks that the money still adds up.

See also [assessment-evals](https://github.com/spaghettigus/assessment-evals), which checks what the model wrote.

| Part | Language | What it owns |
|---|---|---|
| [`sql/`](sql/functions.sql) | PostgreSQL SQL | Job limits, credit holds and settlement, claims, cleanup, [the invariant query](sql/invariants.sql), and the six broken copies |
| [`typescript/`](typescript/README.md) | TypeScript | Database client, stream reassembly, idle deadline, retry budget, circuit breaker, call records, worker |
| [`python/`](python/README.md) | Python | Eight hammer scenarios, the broken-copy gate, a Hypothesis model test, and a lock benchmark |

## The Problem

A job that calls a language model takes seconds to minutes, costs money on every call and can fail after the money
is spent.

The obvious way to limit running jobs is to count them and then insert the new one. Requests that arrive together all
read the same low count, and all of them get in. (An earlier version of the production system did exactly this.) A worker
that dies mid-stream is a different problem: the job is delivered again, and the user can be charged for both attempts.
Providers also stall while still sending keep-alive pings, so a simple timeout never fires, and a burst of HTTP 429s
gets worse when two layers of code are both retrying.

Here the count and the insert share one `READ COMMITTED` transaction behind a lock. Credit is held when a job is
admitted and settled once at what the job actually cost, so every balance equals the sum of its ledger entries. Workers
write with an attempt number, so one that finishes late can't overwrite the one that replaced it.

## Why Each Module Exists

**Ledger and dispatch** (`sql/functions.sql`, `typescript/src/store.ts`). All seven functions follow one lock
order: member advisory lock, organization row `FOR NO KEY UPDATE`, job row, wallet row. That order is what keeps two of
them from deadlocking. The details are in [`docs/design.md`](docs/design.md) and
[`spec/ledger-and-dispatch.md`](spec/ledger-and-dispatch.md).

**Model gateway** (`typescript/src/gateway.ts`, `sse.ts`, `budget.ts`, `breaker.ts`, `telemetry.ts`). It puts a
streamed reply back together, keeps costs exact past 2⁵³, and drops a stream that has stopped producing content even if
the pings keep coming. Every call in a job draws on one retry budget. The circuit breaker treats throttling
(`open_pacing`) and outages (`open_refusing`) separately, because a throttle is worth waiting out and a broken service
isn't. The full rules are in [`spec/gateway.md`](spec/gateway.md).

**Hammer and model test** (`python/`). A unit test on one connection can't show a race, so the hammer lines up many
connections behind a barrier and lets them go together. It also kills workers, sends them 429 storms, and requires
each broken copy to fail. A separate Hypothesis test runs random sequences of operations and compares PostgreSQL with a
small in-memory model after every step.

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

Each file in `sql/broken/` is one function from `sql/functions.sql` with one guard removed. `just broken 20` checks that
the real functions pass, installs each broken copy, requires its scenario to fail in the expected way, and puts the real
function back (120 / 120 caught in 7.7 seconds).

| Broken variant | Guard removed | Target scenario | Caught (20 runs) | Observed failure |
|---|---|---|---:|---|
| [`admit_no_advisory_lock.sql`](sql/broken/admit_no_advisory_lock.sql) | Member advisory lock in `admit_job` | `cap_race` | 20 / 20 | Solo cap 3 overshot (15–16 admitted) |
| [`admit_no_org_lock.sql`](sql/broken/admit_no_org_lock.sql) | Org `FOR NO KEY UPDATE` in `admit_job` | `cap_race` | 20 / 20 | Org cap 4 overshot (7–8 admitted) |
| [`finish_no_wallet_lock.sql`](sql/broken/finish_no_wallet_lock.sql) | Wallet `FOR UPDATE` in `finish_job` | `last_dollar` | 20 / 20 | Stale free balance trips `CHECK (held_micro <= balance_micro)` |
| [`usage_no_job_lock.sql`](sql/broken/usage_no_job_lock.sql) | Job `FOR SHARE` in `record_usage` | `late_usage` | 20 / 20 | Usage rows land with `charged_micro IS NULL` on a succeeded job |
| [`finish_no_attempt_check.sql`](sql/broken/finish_no_attempt_check.sql) | `attempt IS DISTINCT FROM p_attempt` in `finish_job` | `late_finisher` | 20 / 20 | Stale attempt 1 returns `ok` and overwrites attempt 2 |
| [`sweep_no_recheck.sql`](sql/broken/sweep_no_recheck.sql) | `FOR UPDATE SKIP LOCKED` in `sweep_job` | `sweep_race` | 20 / 20 | Double hold release (`held_micro` drops below 500 or trips `CHECK >= 0`) |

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

With 16 concurrent admissions on one member or one organization, median latency goes from 0.93 ms to 1.50–1.63 ms and
throughput settles around 8,000–8,700 admissions per second. A model call takes seconds, so the lock is cheap. That
said, these figures come from one Mac talking to itself. With a remote PostgreSQL, the lock is also held for the
network round trips, so expect worse.

### Key tradeoffs

`admit_job`, `finish_job` and `sweep_job` refuse to run under `REPEATABLE READ` or `SERIALIZABLE`. A stricter isolation
level sounds safer, but its snapshot is taken before the lock wait and misses whatever was committed during it.

Sending the same `call_id` to `record_usage` twice returns `'duplicate'` if the job, attempt and cost match. If they
don't, it raises, because dropping the second one quietly would lose track of money.

A model call that already ran can't be un-run. When it costs more than the wallet can cover, `finish_job` charges what
is there and records the rest as absorbed. It doesn't fail the job or let the balance go negative.

## Run the Tests Locally

No API key or external network service is used. With [mise](https://mise.jdx.dev) and PostgreSQL 16 installed (or
with `DATABASE_URL` pointing at a running PostgreSQL 16 database, or `PG_BIN` pointing at PostgreSQL binaries):

```sh
mise install       # fetches pinned Node, pnpm, Python, uv and just from mise.toml
just verify        # TypeScript suite + Python suite (hammer, broken variants, Hypothesis model test)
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

Nothing here is copied from the production code. Every file was written from a spec, and the defaults are round numbers
chosen to differ from production.

| Area | This repository | Production system |
|---|---|---|
| Job queue and redelivery | PostgreSQL `job` table with `FOR UPDATE SKIP LOCKED`, leases and attempt fencing tokens (this repository's own stand-in) | Managed external task queue that redelivers jobs when a worker dies; `SKIP LOCKED` is used only in cleanup sweeps |
| Ledger features | Single balance and hold per member, `grant` and `charge` entries | Multi-bucket credit reserves, expiring allowances, refunds and organization pools |
| Pricing and models | Scripted local HTTP provider with round token/cost fixtures | Real provider APIs, model routing, pricing schedules and plan multipliers |
| Breaker and timeouts | Configurable round defaults (thresholds of 3, 500–1000 ms cooldowns, 5 s idle timeout) | Production-calibrated budgets, cooldowns and deadlines |
| Queue fairness | First-in, first-out (`ORDER BY created_at, id`) | Per-organization scheduling beyond hard concurrency caps |

The hammer runs against one local PostgreSQL. It doesn't test failover, a network split between the worker and the
database, or workers whose clocks disagree (every lease timestamp uses PostgreSQL's clock).
