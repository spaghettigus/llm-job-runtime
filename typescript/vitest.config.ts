import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    // store.test.ts and worker.test.ts share one DATABASE_URL and truncate it between tests, so
    // their files must not overlap. gateway.test.ts needs no database and is quick either way.
    fileParallelism: false,
    testTimeout: 30_000,
    hookTimeout: 120_000,
  },
});
