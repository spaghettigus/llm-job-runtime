# Changelog

0.1.0 has [a note](docs/notes/0.1-catching-concurrency-faults.md) on what went wrong while I was building it.

## 0.1.1 (2026-12-22)

- Fixed: a stream that says it's done before it sends its usage is now a retryable error, so a call can't succeed at zero
  cost.
- Fixed: the worker keeps polling after a database error. It used to exit as if the queue were empty.
- Corrected: the docs said a job has one retry budget. Each claim of a job gets its own. A new test pins that, and another
  pins what is recorded for a stream that's cut off.
- CI posts the hammer's results, and what each broken copy changes, in its Job Summary.
- A shorter README. The full results and benchmark tables are now in [`docs/design.md`](docs/design.md). American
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
