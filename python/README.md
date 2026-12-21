# Python concurrency hammer and model test

This package drives concurrent PostgreSQL connections and real Node worker subprocesses against
the SQL functions and checks the invariants in [`../sql/invariants.sql`](../sql/invariants.sql).
It also runs a Hypothesis stateful model test comparing PostgreSQL against an in-memory model.

## Commands (without `just`)

Build `../typescript/dist/worker-cli.js` first (`cd ../typescript && pnpm build`), then:

```sh
uv sync
uv run ruff format --check .
uv run ruff check .
uv run mypy --strict src tests
DATABASE_URL=postgres://... uv run pytest -q
DATABASE_URL=postgres://... uv run python -m llm_job_hammer run --runs 20
DATABASE_URL=postgres://... uv run python -m llm_job_hammer broken --runs 20
DATABASE_URL=postgres://... uv run python -m llm_job_hammer bench
```
