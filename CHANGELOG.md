# Changelog

0.1.0 has [a note](docs/notes/0.1-catching-concurrency-faults.md) on what went wrong while I was building it.

## 0.2.0 (2026-12-22)

- Added: when a call is cut off before the provider says what it cost, the log keeps an estimate of its input cost in
  `estimatedCostMicro`. The user isn't charged for it. Give the gateway an `estimateInputCostMicro`, or the worker
  `--input-estimate-micro`.
- Fixed: a stream that says it's done before it sends its usage is now a retryable error, so a call can't succeed at zero
  cost.
- Fixed: with `--exit-when-idle`, a database error made the worker exit as if the queue were empty. It keeps polling now.
- Corrected: the docs said a job has one retry budget. Each claim of a job gets its own, and a new
  test pins that.
- CI posts the hammer's results, and what each broken copy changes, in its Job Summary.
- A new README, with a diagram that fits a phone (`docs/diagrams/`). The full results and benchmark tables are now in [`docs/design.md`](docs/design.md). American
  spelling.

## 0.1.0 (2026-12-21)

- PostgreSQL schema, seven transaction functions (`grant_credit`, `admit_job`, `claim_job`, `renew_lease`,
  `record_usage`, `finish_job`, `sweep_job`), canonical invariant query (`sql/invariants.sql`), and six
  broken-on-purpose SQL variants (`sql/broken/`).
- TypeScript `RuntimeStore` (`bigint` micro-dollar parsing), SSE stream reassembly, idle deadline that ignores
  keep-alive pings, per-job `RetryBudget`, two-mode `CircuitBreaker` (`open_pacing` and `open_refusing`), JSONL
  telemetry, `ScriptedProvider` HTTP server, and `worker-cli.js`.
- Python concurrency hammer (`cap_race`, `last_dollar`, `late_usage`, `worker_killed`, `late_finisher`,
  `sweep_race`, `double_delivery`, `throttle_storm`), broken-variant gate with per-variant failure signatures,
  Hypothesis stateful model test against an in-memory reference model, and admission lock contention benchmark.
- Release note: [Three concurrency faults caught before tagging v0.1.0](docs/notes/0.1-catching-concurrency-faults.md).
