# Design

A user asks for work that needs one or more calls to a language model. Each call costs money, takes seconds to
minutes, and can fail halfway. This repository runs that work so that four things stay true however many requests
arrive at once and wherever a process dies:

1. No user and no organization has more jobs running than its cap.
2. No balance is overspent, and every balance equals the sum of its ledger entries.
3. Every job ends exactly once.
4. A user pays once for the attempt that produced the result, and for nothing else.

The rules live in PostgreSQL functions, because each one is a statement about rows that several processes touch at
the same time. The TypeScript worker and the Python hammer call the same functions.

## Tables

| Table | Holds |
|---|---|
| `org` | `id`, `max_running` |
| `member` | `id`, `org_id` (nullable), `max_running` |
| `wallet` | `member_id`, `balance_micro`, `held_micro`, with `CHECK (0 <= held_micro AND held_micro <= balance_micro)` |
| `job` | `id`, `member_id`, `org_id`, `state`, `hold_micro`, `attempt`, `lease_until`, `result`, `failure`, timestamps |
| `usage` | One row per model call: `call_id` (unique), `job_id`, `attempt`, `cost_micro`, `charged_micro` |
| `ledger_entry` | Append-only: `member_id`, `job_id`, `kind` (`grant`, `charge`), signed `amount_micro` |

Money is a whole number of millionths of a dollar in `bigint`. `job.state` is `queued`, `running`, `succeeded` or
`failed`. The last two are terminal. A job counts against the caps while it is queued or running. `usage.charged_micro` is
null until the job ends. It is then the part of the call's cost the user paid, and the rest was absorbed. Holds and
costs have `CHECK (… >= 0)`, and the attempt limit is at least 1, because a limit of 0 would leave a queued job that
nothing may claim and nothing sweeps.

A `UNIQUE (job_id) WHERE kind = 'charge'` index makes a second charge for a job impossible even if the code above it
is wrong. The hammer checks the total charged as well, because the index would block a second charge and
hide whatever tried to make it.

## Functions

Each function is one transaction. All of them assume `READ COMMITTED`, under which a statement sees everything
committed before it started. `admit_job`, `finish_job` and `sweep_job` raise under any other level: with a snapshot
taken before the lock, `admit_job` would miss jobs it was waiting for and `finish_job` or `sweep_job` would miss
usage rows committed while waiting for the job lock.

**Lock order**, the same everywhere, so that no two functions can deadlock: member advisory lock, org row, job row,
wallet row.

### `admit_job(member, hold_micro)`

1. Take the member's transaction-level advisory lock.
2. Count the member's unfinished jobs. At the cap: refuse with `member_cap`.
3. If the member has an organization, lock its row `FOR NO KEY UPDATE`, count its unfinished jobs, and refuse with
   `org_cap` at the cap.
4. Lock the wallet. If `balance - held < hold_micro`, refuse with `insufficient_balance`. Otherwise raise `held`.
5. Insert the job as `queued`.

A refusal is a returned value and changes nothing. The count and the insert share a transaction and a lock because
counting first and inserting later lets every parallel request read the same low count.

### `claim_job(lease)`

Picks the oldest job that is `queued`, or `running` with an expired lease, using `FOR UPDATE SKIP LOCKED`. Sets it
`running`, adds one to `attempt`, sets the lease, and returns the job with its attempt number. A job already claimed
`max_attempts` times is not claimed again; the sweep ends it.

The attempt number is a fencing token. Every later write by the worker names it, and a write that names an old
attempt changes nothing and returns `stale`.

### `renew_lease(job, attempt, lease)`

Extends the lease when the attempt is current and the job is running. Otherwise returns `stale`, and the worker stops.

### `record_usage(job, attempt, call_id, cost_micro)`

Locks the job row `FOR SHARE`, then inserts the call's cost. Repeating a `call_id` does nothing. Usage is recorded
even for a stale attempt, because the money was spent. If the job has already ended, the row arrives with
`charged_micro = 0`.

The lock is what makes settlement consistent. Without it, `record_usage` can read the job as still `running` while
`finish_job` holds the job row, wait on the foreign-key check until `finish_job` commits, and then insert a row with
`charged_micro = NULL` onto a terminal job, so the call is neither charged nor absorbed. Several calls of one job can
still record at once, because shared locks do not block each other.

### `finish_job(job, attempt, succeeded, result)`

1. Lock the job row. If it is terminal or the attempt is not current, return `stale` and change nothing.
2. Lock the wallet `FOR UPDATE`. Two jobs of one member can finish together, and neither holds the advisory lock.
3. On success, the amount owed is the sum of this attempt's usage. Charge it up to the hold plus whatever is free in
   the wallet, and absorb the rest. On failure the amount owed is zero.
4. Release the hold, lower the balance, and write one `charge` entry when the amount is above zero. Spread the amount
   over this attempt's calls in the order they were made, and set `charged_micro = 0` on every other row of the job.
5. Set the terminal state.

### `sweep_job()`

Takes one job that is out of attempts and whose lease has expired, fails it, releases its hold and returns its id, or
returns null when there is none. It re-checks both conditions under the row lock, so a worker that finishes first
wins and the sweep changes nothing.

It handles one job for each transaction on purpose. A sweep over many jobs would hold one member's wallet while it
waited for that member's next job, and a worker finishing that job waits for the wallet, which is a deadlock.

## Gateway

The worker calls a model through a gateway, which is tested on a virtual clock against a scripted local provider.

- **Streaming.** Server-sent events are reassembled into the reply a non-streamed call would have returned.
- **Idle deadline.** The call ends when no content arrives for a set time. Keep-alive pings do not reset it, because a
  stalled server can go on sending them.
- **One retry budget per claim.** Every attempt at every call a worker makes for a job draws on it, so retries inside
  the worker cannot multiply. A job that is claimed again starts a new budget, so the most it can send is the budget times
  `max_attempts`. That takes a worker that died, lost its lease or met an open breaker, because a job that runs out of
  budget fails and is not claimed again. A stated `retry-after` is honored when it fits the budget and ends the call when
  it does not.
- **Circuit breaker, two modes.** Repeated throttling opens it in `pacing` mode: the service is up but busy, so
  callers wait, then one probe goes through. Repeated server errors open it in `refusing` mode: callers fail at once
  instead of waiting on something that may be down. A call that ended without showing whether the service works, such as one
  cut by the job's own deadline, moves the breaker in neither direction.
- **Records.** One JSON line per attempt (job, call, attempt, latency, time to first content, tokens, cost, outcome),
  and a separate line when the breaker changes state. A stream that is cut off has not sent its cost yet, so its line
  carries an estimate of the input cost, marked as one. No usage row is written, so the user is not charged for it.

## How it is checked

**Hammer.** A Python program opens many real connections, starts real worker processes and kills some of them, then
reads the tables and checks the four statements at the top.

| Scenario | What it does | What must hold |
|---|---|---|
| `cap_race` | Parallel admissions, once from one member with no organization and once from many members of one | Running jobs never exceed either cap, and the caps are reached |
| `last_dollar` | Admissions and finishing jobs of one member change a nearly empty wallet together | `held <= balance`, and the balance equals the sum of the ledger |
| `late_usage` | Usage is recorded while the job finishes | Every call ends either charged or absorbed, and the charges add up to the entry |
| `worker_killed` | `SIGKILL` during a streamed reply | Another worker finishes the job, and it is charged once |
| `late_finisher` | A worker finishes after its lease expired and the job was claimed again | Its write is `stale`; one result, one charge |
| `sweep_race` | The sweep and a finishing worker reach one job together | One terminal state; the hold is released once |
| `double_delivery` | `finish_job` and `record_usage` are each sent six times in parallel | One charge |
| `throttle_storm` | The provider answers a burst with 429 | Attempts stay inside each claim's budget; the breaker paces |

**Broken on purpose.** `sql/broken/` holds one replacement function per guard: no advisory lock, no organization
lock, `finish_job` without the wallet lock, `record_usage` without the job lock, `finish_job` without the attempt
check, `sweep_job` without the re-check. CI installs each and requires the hammer to fail on the scenario named for
it.

**Model test.** Hypothesis generates sequences of grants, admissions, claims, usage, finishes, lease expiries and
sweeps, applies them to the database and to a small in-memory model, and compares every balance and state after each
step.

### Twenty runs in a row

`just hammer 20` on an Apple M5 Max with PostgreSQL 16.13: all eight scenarios passed all 20 times (160 runs in 67.3
seconds).

| Scenario | What it tests | Typical time |
| --- | --- | ---: |
| `cap_race` | 16 concurrent connections racing solo-member (cap 3) and 8-member org (cap 4) admissions | 0.30 s |
| `last_dollar` | Concurrent `finish_job` (usage > hold) and `admit_job` against a tight wallet | 0.40 s |
| `late_usage` | `finish_job` racing 8 concurrent `record_usage` connections on one job | 0.36 s |
| `worker_killed` | Real Node worker killed with `SIGKILL` mid-stream; second worker finishes and charges once | 0.75 s |
| `late_finisher` | Expired attempt 1 tries to finish after attempt 2 claimed the job | 0.08 s |
| `sweep_race` | Three `sweep_job` connections racing `finish_job` on an expired max-attempt job with a second active hold | 0.35 s |
| `double_delivery` | Six parallel `record_usage` calls with one `call_id`, then six parallel `finish_job` calls | 0.14 s |
| `throttle_storm` | Persistent 429 storm (exact budget cap) and transient 429 burst (`closed → open_pacing → half_open → closed`) | 0.74 s |

### Cost of the admission lock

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

## What this leaves out

- **The queue is this repository's own.** The production system it is simplified from uses a managed task queue, which
  redelivers a job when a worker dies. The table with `SKIP LOCKED`, leases and attempt numbers stands in for it.
- Prices, plans and real model names. Costs come from the scripted provider.
- Refunds, credit that expires, and pooled balances.
- Fairness between organizations beyond the caps. The queue is first in, first out.
