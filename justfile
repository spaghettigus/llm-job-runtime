# One recipe per part of the repository, and `verify` for the full local gate.
# Set DATABASE_URL to use an existing PostgreSQL instance, or set PG_BIN (or put
# PostgreSQL 16 on PATH) to let scripts/with-pg.sh start a disposable one.

default: verify

# Full local check: TypeScript suite plus Python suite (which includes all 8 hammer scenarios,
# all 6 broken variants, and the Hypothesis model test). CI also runs `hammer 5` and `broken 5`.
verify: typescript python

_build-ts:
    cd typescript && pnpm install --frozen-lockfile --silent && pnpm build

# Pure virtual-clock gateway tests (no PostgreSQL needed).
gateway:
    cd typescript && pnpm install --frozen-lockfile --silent
    cd typescript && pnpm exec vitest run test/gateway.test.ts

# Format check, typecheck, build, and full TypeScript suite against PostgreSQL.
typescript:
    cd typescript && pnpm install --frozen-lockfile --silent
    cd typescript && pnpm exec prettier --check .
    cd typescript && pnpm exec tsc --noEmit
    cd typescript && pnpm build
    ./scripts/with-pg.sh sh -c 'cd typescript && pnpm test'

# Format check, lint, strict types, Hypothesis model test, and hammer/broken pytest suite.
python: _build-ts
    python3 docs/diagrams/draw.py --check
    cd python && uv sync --quiet
    cd python && uv run ruff format --check .
    cd python && uv run ruff check .
    cd python && uv run mypy --strict src tests
    cd python && uv run ruff check --config pyproject.toml ../docs/diagrams
    cd python && uv run ruff format --check --config pyproject.toml ../docs/diagrams
    ./scripts/with-pg.sh sh -c 'cd python && uv run pytest -q'

# Redraw the diagrams from their .toml files and update the pages that show them.
diagrams:
    python3 docs/diagrams/draw.py

# Run all eight concurrency and fault-injection scenarios (`just hammer 20` for 20 runs).
hammer runs="1": _build-ts
    cd python && uv sync --quiet
    ./scripts/with-pg.sh sh -c 'cd python && uv run python -m llm_job_hammer run --runs {{runs}}'

# Install each broken SQL variant in turn and require the hammer to catch it.
broken runs="1": _build-ts
    cd python && uv sync --quiet
    ./scripts/with-pg.sh sh -c 'cd python && uv run python -m llm_job_hammer broken --runs {{runs}}'

# Measure admission lock cost under 1, 4, 8 and 16 concurrent connections.
bench total_ops="800":
    cd python && uv sync --quiet
    ./scripts/with-pg.sh sh -c 'cd python && uv run python -m llm_job_hammer bench --total-ops {{total_ops}}'
