# Changelog

Each release has a short note in [`docs/notes/`](docs/notes/) on what was learned while building it.

## Unreleased

- The README opens with what breaks when a lock is removed, and says how AI agents were used. American spelling.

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
