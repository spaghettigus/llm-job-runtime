# llm-job-runtime

[![ci](https://github.com/spaghettigus/llm-job-runtime/actions/workflows/ci.yml/badge.svg)](https://github.com/spaghettigus/llm-job-runtime/actions/workflows/ci.yml)

This runs long language-model jobs. It holds each user to a limit, and it doesn't charge anyone twice because a worker
died halfway through.

Take one lock out and a limit of 3 jobs lets in 15 or 16. I know because the repo keeps six broken copies of its own SQL
functions, each missing one guard, and CI fails unless the tests catch every one.

Clean-room illustration simplified from a production system I built solo ([RPGLMS](https://rpglms.com/engineering/)).

Dillon Augustus Simmons, Ed.D.

Where to start:

1. [What broke with each guard removed](#with-a-guard-removed), and [the six broken copies](sql/broken). Every
   [`ci` run](https://github.com/spaghettigus/llm-job-runtime/actions/workflows/ci.yml) posts fresh results in its Job
   Summary, which GitHub only shows if you're signed in.
2. [The design](docs/design.md): the tables, the lock order and the four things that have to stay true.
3. The specs for the [ledger](spec/ledger-and-dispatch.md) and the [gateway](spec/gateway.md).

```mermaid
flowchart TD
    R[Request] --> A["admit_job<br/>check the limits, hold the credit"]
    A --> Q[(job table)]
    Q --> C["claim_job<br/>one worker takes the job"]
    C --> G["gateway<br/>stream the model's reply"]
    G --> U["record_usage<br/>write down what the call cost"]
    U --> F["finish_job<br/>charge once"]
    Q --> S["sweep_job<br/>fail a job no worker finished"]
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
admitted and settled once, from the calls that finished, so every balance equals the sum of its ledger entries.
Workers write with an attempt number, so one that finishes late can't overwrite the one that replaced it.

## Why Each Module Exists

**Ledger and dispatch** (`sql/functions.sql`, `typescript/src/store.ts`). All seven functions follow one lock
order: member advisory lock, organization row `FOR NO KEY UPDATE`, job row, wallet row. That order is what keeps two of
them from deadlocking. The details are in [`docs/design.md`](docs/design.md) and
[`spec/ledger-and-dispatch.md`](spec/ledger-and-dispatch.md).

**Model gateway** (`typescript/src/gateway.ts`, `sse.ts`, `budget.ts`, `breaker.ts`, `telemetry.ts`). It puts a
streamed reply back together, keeps costs exact past 2⁵³, and drops a stream that has stopped producing content even
if the pings keep coming. The calls a worker makes for a job share one retry budget. If that worker dies or gives up
and the job is claimed again, the new claim starts a new budget, so the most a job can send is the budget times its
claims. The circuit breaker treats throttling (`open_pacing`) and outages (`open_refusing`) separately, because a
throttle is worth waiting out and a broken service isn't. The full rules are in [`spec/gateway.md`](spec/gateway.md).

**Hammer and model test** (`python/`). A unit test on one connection can't show a race, so the hammer lines up many
connections behind a barrier and lets them go together. It also kills workers, sends them 429 storms, and requires
each broken copy to fail. A separate Hypothesis test runs random sequences of operations and compares PostgreSQL with a
small in-memory model after every step.

## Design & Tradeoffs

### With every guard in place

`just hammer 20` passes all eight scenarios 20 times in a row (160 scenario runs in 67.3 seconds on an Apple M5 Max,
PostgreSQL 16.13). What each scenario does, and how long it takes, is in [the design](docs/design.md#twenty-runs-in-a-row).

### With a guard removed

Each file in `sql/broken/` is one function from `sql/functions.sql` with one guard removed. `just broken 20` checks that
the real functions pass, installs each broken copy, requires its scenario to fail in the expected way, and puts the real
function back (120 / 120 caught in 7.7 seconds).

| Guard removed | What went wrong | Scenario | Caught |
|---|---|---|---:|
| [Member lock in `admit_job`](sql/broken/admit_no_advisory_lock.sql) | A limit of 3 let in 15–16 | `cap_race` | 20 / 20 |
| [Organization lock in `admit_job`](sql/broken/admit_no_org_lock.sql) | A limit of 4 let in 7–8 | `cap_race` | 20 / 20 |
| [Wallet lock in `finish_job`](sql/broken/finish_no_wallet_lock.sql) | It worked from a stale balance and hit the check that held credit can't exceed it | `last_dollar` | 20 / 20 |
| [Job lock in `record_usage`](sql/broken/usage_no_job_lock.sql) | Calls on a finished job were neither charged nor absorbed | `late_usage` | 20 / 20 |
| [Attempt check in `finish_job`](sql/broken/finish_no_attempt_check.sql) | Attempt 1 finished late and overwrote attempt 2 | `late_finisher` | 20 / 20 |
| [Row lock in `sweep_job`](sql/broken/sweep_no_recheck.sql) | The same hold was released twice | `sweep_race` | 20 / 20 |

### Cost of the admission lock

With 16 admissions at once on one member or one organization, the median goes from 0.93 ms to 1.50–1.63 ms, at about
8,000–8,700 admissions per second ([full table](docs/design.md#cost-of-the-admission-lock)). A model call takes seconds,
so the lock is cheap. That said, these figures come from one Mac talking to itself. With a remote PostgreSQL, the lock is
also held for the network round trips, so expect worse.

### Key tradeoffs

`admit_job`, `finish_job` and `sweep_job` refuse to run under `REPEATABLE READ` or `SERIALIZABLE`. A stricter isolation
level sounds safer, but its snapshot is taken before the lock wait and misses whatever was committed during it.

Sending the same `call_id` to `record_usage` twice returns `'duplicate'` if the job, attempt and cost match. If they
don't, it raises, because dropping the second one quietly would lose track of money.

A model call that already ran can't be un-run. When it costs more than the wallet can cover, `finish_job` charges what
is there and records the rest as absorbed. It doesn't fail the job or let the balance go negative.

## Run the Tests Locally

No API key or external network service is used. You need [mise](https://mise.jdx.dev) and PostgreSQL 16, which mise
doesn't install:

```sh
brew install postgresql@16                            # macOS; any PostgreSQL 16 will do
export PG_BIN="$(brew --prefix postgresql@16)/bin"    # not needed if initdb is on your PATH
mise trust && mise install                            # fetches pinned Node, pnpm, Python, uv and just from mise.toml
mise exec -- just verify                              # TypeScript suite + Python suite
```

The tests start their own throwaway PostgreSQL. If `DATABASE_URL` is set they use that one instead, and they empty the
tables `job`, `usage`, `wallet`, `member`, `org` and `ledger_entry` as they go. Don't point it at anything you'd miss.

One part at a time (put `mise exec --` in front if mise isn't activated in your shell):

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

A stream that's cut off never sends its cost, because the cost comes last. That call is logged at 0 and no usage is
recorded for it. The user isn't charged, but the provider may still send the bill, and nothing here estimates it.

The hammer runs against one local PostgreSQL. It doesn't test failover, a network split between the worker and the
database, or workers whose clocks disagree (every lease timestamp uses PostgreSQL's clock).
