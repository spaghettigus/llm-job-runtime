# llm-job-runtime

[![ci](https://github.com/spaghettigus/llm-job-runtime/actions/workflows/ci.yml/badge.svg)](https://github.com/spaghettigus/llm-job-runtime/actions/workflows/ci.yml)

This is a small, public version of how I run long AI jobs in [RPGLMS](https://rpglms.com), my learning platform.

When a teacher asks RPGLMS for a lesson, the AI model can take minutes to write it, and every call costs money. In
those minutes a server can crash, the model can stall, or the teacher can click the button ten more times. This code
makes sure that:

- nobody runs more jobs than their limit, even when the requests arrive at the same moment
- a job survives a crash, because another worker picks it up
- the user pays once, for the run that finished
- a call that stalls is cut off and tried again

To test it, I took the safety checks out one at a time. The repo keeps six broken copies of its own database code, each
missing one check, and the build fails unless the tests catch all six. With one lock gone, a limit of 3 jobs let in 15
or 16.

The database code is PostgreSQL, the workers are TypeScript, and the stress tests are Python.

Dillon Augustus Simmons, Ed.D.

<!-- diagram: job -->
<picture>
  <source media="(max-width: 700px)" srcset="docs/diagrams/job-narrow.svg">
  <img src="docs/diagrams/job-wide.svg" width="100%" alt="What happens to one job. 1. Ask: If the user is under their limit and can afford it, the likely cost is set aside. If not, nothing is spent. 2. Wait in line: The job is saved in PostgreSQL, so a restart can’t lose it. Workers take the oldest job first. 3. Run: A worker calls the AI model and records what each finished call cost. 4. Pay once: The user pays for the run that finished. Whatever was set aside and not used goes back. If a worker dies partway: Another worker picks up the job and starts it again. If every try fails, the job is marked failed and the user pays nothing.">
</picture>
<!-- end diagram -->

The small gray names are the database functions behind each step.

## How I know it works

The stress test opens a lot of connections at once, kills real workers partway through a job, and then checks that the
money still adds up. I call it the hammer. It has eight tests.

- With everything in place, all eight pass 20 times in a row. That's 160 runs in 67.3 seconds on an Apple M5 Max
  with PostgreSQL 16.13. [What each one does](docs/design.md#twenty-runs-in-a-row)
- With one safety check taken out, the hammer catches all six broken copies 20 times out of 20. That's 120 runs in
  7.7 seconds.

| What I took out | What went wrong |
|---|---|
| [The user's lock](sql/broken/admit_no_advisory_lock.sql) | A limit of 3 let in 15–16 |
| [The organization's lock](sql/broken/admit_no_org_lock.sql) | A limit of 4 let in 7–8 |
| [The wallet lock](sql/broken/finish_no_wallet_lock.sql) | It did the math on an old balance, and the database refused to save it |
| [The job lock](sql/broken/usage_no_job_lock.sql) | Some calls were never accounted for |
| [The check on which try this is](sql/broken/finish_no_attempt_check.sql) | A worker that came back late overwrote the newer try |
| [The cleanup's lock](sql/broken/sweep_no_recheck.sql) | The same held credit was given back twice |

The spec lists [which test catches which copy](spec/ledger-and-dispatch.md#5-broken-on-purpose-variants-sqlbroken).

Every [`ci` run](https://github.com/spaghettigus/llm-job-runtime/actions/workflows/ci.yml?query=branch%3Amain) posts new
results in its Job Summary. GitHub only shows those if you're signed in.

A separate test runs random sequences of operations and compares PostgreSQL with a small in-memory model after every
step.

## How it works

### Limits

Seven PostgreSQL functions do everything that touches shared rows, so every worker
takes the same locks in the same order. The obvious way to enforce a limit is to count the running jobs and then add
the new one. Requests that arrive together all read the same low count, and all of them get in. An earlier version of
RPGLMS did exactly this. Here the count and the new job are saved together, behind a lock.

### Crashes

Every try has a number. When a worker dies, another one claims the job and the number goes up. If the first worker
comes back late, it still has the old number, and the database turns it away.

### Money

The likely cost is set aside before the job starts. When it finishes, the user pays
for the calls that the winning try made, and the rest goes back. If the calls cost more than the user has, they pay
what's there and the rest is written down as absorbed.

### Stalled calls

A stuck provider can keep a connection open for a long time by sending keep-alive
signals, so the timer only counts real text. After 5 seconds without any, the call is dropped and tried again.

The price arrives at the end of the stream, so a dropped call
never says what it cost. The log keeps an estimate of the input, marked as an estimate. The user isn't charged for it.
RPGLMS handles it the same way.

### Retries

All the calls a worker makes for a job share one budget. If the job is claimed again, the new
claim starts a new one, so the most a job can send is the budget times its claims. When the provider keeps saying to
slow down, calls wait while one goes through as a test, and if that one works the rest follow. When the provider keeps
failing, calls are refused for a moment, so nobody waits on something that's down.

The details are in [the design notes](docs/design.md) and the specs for the [ledger](spec/ledger-and-dispatch.md) and
the [gateway](spec/gateway.md).

## Three decisions you might question

It insists on PostgreSQL's default isolation level, `READ COMMITTED`. The next level up, `REPEATABLE READ`, sounds
safer. But it takes its snapshot before it waits for the lock, so it misses whatever was saved during the wait.
`admit_job`, `finish_job` and `sweep_job` won't run under it.

Recording the same call twice is fine, unless the numbers differ. If the job, try and cost match, the second one is
ignored. If they don't, it's an error, because dropping it quietly would lose track of money.

The lock costs something. With 16 requests at once for one user or one organization, the median goes from 0.93 ms
to 1.50–1.63 ms, at about 8,000–8,700 a second ([full table](docs/design.md#cost-of-the-admission-lock)). A model call
takes seconds, so that's cheap. These figures come from one Mac talking to itself, though. With PostgreSQL on another
machine the lock is also held during the network trips, so expect worse.

## Run it

It needs no API key and calls no outside service. You need [mise](https://mise.jdx.dev) and PostgreSQL 16, which mise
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

## Where things are

| Part | What it holds |
|---|---|
| [`sql/`](sql/functions.sql) | The seven database functions, [the query that checks the money adds up](sql/invariants.sql), and the six broken copies |
| [`typescript/`](typescript/README.md) | The worker, and the gateway that calls the model |
| [`python/`](python/README.md) | The hammer, the random-sequence test, and the lock benchmark |

Part of a set from building [RPGLMS](https://rpglms.com):

- [quiz-checkup](https://github.com/spaghettigus/quiz-checkup) — try the checks in your browser
- [assessment-evals](https://github.com/spaghettigus/assessment-evals) — how the checks work, and how often they're wrong
- **llm-job-runtime** — running long AI jobs without losing work or money
- [rpglms-mcp](https://github.com/spaghettigus/rpglms-mcp) — letting AI assistants draft courses, with a validation loop

## What's different from RPGLMS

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
