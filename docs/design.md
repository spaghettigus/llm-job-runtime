# Design

A user asks for work that needs one or more calls to a language model. Each call costs money, takes seconds to
minutes, and can fail halfway. This repository runs that work so that four things stay true however many requests
arrive at once and wherever a process dies:

1. No user and no organisation has more jobs running than its cap.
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
is wrong. The hammer therefore checks the total charged as well, because an index that hides a bug is still a bug.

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
3. If the member has an organisation, lock its row `FOR NO KEY UPDATE`, count its unfinished jobs, and refuse with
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
- **One retry budget per job.** Every attempt at every call draws on it, so retries at two layers cannot multiply. A
  stated `retry-after` is honoured when it fits the budget and ends the call when it does not.
- **Circuit breaker, two modes.** Repeated throttling opens it in `pacing` mode: callers wait, then one probe goes
  through. Repeated server errors open it in `refusing` mode: callers fail at once. Waiting out a throttle is useful,
  and waiting on a broken service is not. A call that ended without showing whether the service works, such as one
  cut by the job's own deadline, moves the breaker in neither direction.
- **Records.** One JSON line per attempt (job, call, attempt, latency, time to first content, tokens, cost, outcome),
  and a separate line when the breaker changes state.

## How it is checked

**Hammer.** A Python program opens many real connections, starts real worker processes and kills some of them, then
reads the tables and checks the four statements at the top.

| Scenario | What it does | What must hold |
|---|---|---|
| `cap_race` | Parallel admissions, once from one member with no organisation and once from many members of one | Running jobs never exceed either cap, and the caps are reached |
| `last_dollar` | Admissions and finishing jobs of one member change a nearly empty wallet together | `held <= balance`, and the balance equals the sum of the ledger |
| `late_usage` | Usage is recorded while the job finishes | Every call ends either charged or absorbed, and the charges add up to the entry |
| `worker_killed` | `SIGKILL` during a streamed reply | Another worker finishes the job, and it is charged once |
| `late_finisher` | A worker finishes after its lease expired and the job was claimed again | Its write is `stale`; one result, one charge |
| `sweep_race` | The sweep and a finishing worker reach one job together | One terminal state; the hold is released once |
| `double_delivery` | `finish_job` and `record_usage` are each sent twice in parallel | One charge |
| `throttle_storm` | The provider answers a burst with 429 | Attempts stay inside every job's budget; the breaker paces |

**Broken on purpose.** `sql/broken/` holds one replacement function per guard: no advisory lock, no organisation
lock, `finish_job` without the wallet lock, `record_usage` without the job lock, `finish_job` without the attempt
check, `sweep_job` without the re-check. CI installs each and requires the hammer to fail on the scenario named for
it. A guard whose removal nothing notices is either untested or unnecessary.

**Model test.** Hypothesis generates sequences of grants, admissions, claims, usage, finishes, lease expiries and
sweeps, applies them to the database and to a small in-memory model, and compares every balance and state after each
step.

## What this leaves out

- **The queue is this repository's own.** The production system it is simplified from uses a managed task queue, which
  redelivers a job when a worker dies. The table with `SKIP LOCKED`, leases and attempt numbers stands in for it.
- Prices, plans and real model names. Costs come from the scripted provider.
- Refunds, credit that expires, and pooled balances.
- Fairness between organisations beyond the caps. The queue is first in, first out.
