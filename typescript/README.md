# TypeScript runtime, gateway and worker

This package holds the PostgreSQL client (`src/store.ts`), the streaming model gateway
(`src/gateway.ts`, `src/sse.ts`, `src/budget.ts`, `src/breaker.ts`, `src/telemetry.ts`), the
scripted HTTP provider (`src/provider.ts`), and the worker CLI (`src/worker.ts`, `src/worker-cli.ts`).

## Commands (without `just`)

```sh
pnpm install --frozen-lockfile
pnpm exec prettier --check .
pnpm exec tsc --noEmit
pnpm build
pnpm exec vitest run test/gateway.test.ts   # no database needed
DATABASE_URL=postgres://... pnpm test       # full suite against PostgreSQL
```
