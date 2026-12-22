import { execFileSync, spawn } from 'node:child_process';
import { mkdtempSync, readFileSync, readdirSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import type { Pool } from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import {
  CircuitBreaker,
  FetchTransport,
  MemorySink,
  ModelGateway,
  RealClock,
  RuntimeStore,
  ScriptedProvider,
  Worker,
  applySchema,
  createPool,
} from '../src/index.js';
import type { WorkerOptions, WorkerStats } from '../src/index.js';
import { requireDatabaseUrl, resetDatabase } from './helpers.js';

/**
 * End-to-end: a real `Worker` against a real PostgreSQL database and a `ScriptedProvider` on a local
 * port. These run on real time, so durations are kept short.
 */

const databaseUrl = requireDatabaseUrl();

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const CLI = path.join(ROOT, 'dist', 'worker-cli.js');

let pool: Pool;
let store: RuntimeStore;
let provider: ScriptedProvider;
let errors: unknown[];

/** Rebuilds `dist/` when it is missing or older than the sources, so the CLI under test is current. */
function ensureBuilt(): void {
  const newest = (dir: string): number =>
    readdirSync(dir, { withFileTypes: true }).reduce((latest, entry) => {
      const full = path.join(dir, entry.name);
      return Math.max(latest, entry.isDirectory() ? newest(full) : statSync(full).mtimeMs);
    }, 0);
  let built = 0;
  try {
    built = statSync(CLI).mtimeMs;
  } catch {
    // Not built yet.
  }
  if (built < newest(path.join(ROOT, 'src'))) {
    execFileSync('pnpm', ['build'], { cwd: ROOT, stdio: 'inherit' });
  }
}

beforeAll(async () => {
  ensureBuilt();
  pool = createPool(databaseUrl);
  store = new RuntimeStore(pool);
  await applySchema(pool);
});

afterAll(async () => {
  await store.close();
});

beforeEach(async () => {
  await resetDatabase(pool);
  provider = await ScriptedProvider.start();
  errors = [];
});

afterEach(async () => {
  await provider.close();
  expect(errors).toEqual([]);
  expect(await store.checkInvariants()).toEqual([]);
});

const BALANCE = 1_000_000n;

/** One member with credit, and `count` admitted jobs. */
async function seed(count: number, maxAttempts = 3): Promise<bigint[]> {
  await store.createMember('m1', 100, null);
  await store.grantCredit('m1', BALANCE);
  const ids: bigint[] = [];
  for (let i = 0; i < count; i += 1) {
    const admitted = await store.admitJob('m1', 10_000n, maxAttempts);
    if (admitted.status !== 'admitted') {
      throw new Error(`admit refused: ${admitted.status}`);
    }
    ids.push(admitted.jobId);
  }
  return ids;
}

interface Built {
  worker: Worker;
  sink: MemorySink;
  breaker: CircuitBreaker;
}

function build(
  options: Partial<WorkerOptions> = {},
  gateway: {
    idleTimeoutMs?: number;
    throttleThreshold?: number;
    pacingCooldownMs?: number;
    errorThreshold?: number;
    refusingCooldownMs?: number;
    estimateInputCostMicro?: (prompt: string) => bigint;
  } = {},
): Built {
  const clock = new RealClock();
  const sink = new MemorySink();
  const breaker = new CircuitBreaker({
    clock,
    sink,
    throttleThreshold: gateway.throttleThreshold,
    pacingCooldownMs: gateway.pacingCooldownMs,
    errorThreshold: gateway.errorThreshold,
    refusingCooldownMs: gateway.refusingCooldownMs,
  });
  const model = new ModelGateway({
    transport: new FetchTransport(provider.url),
    clock,
    breaker,
    sink,
    idleTimeoutMs: gateway.idleTimeoutMs,
    estimateInputCostMicro: gateway.estimateInputCostMicro,
  });
  const worker = new Worker({
    store,
    gateway: model,
    clock,
    pollMs: 10,
    baseBackoffMs: 5,
    maxBackoffMs: 20,
    exitWhenIdle: true,
    onError: (error, context) => errors.push(`${context}: ${String(error)}`),
    ...options,
  });
  return { worker, sink, breaker };
}

async function usageRows(): Promise<Array<Record<string, string>>> {
  const result = await pool.query(
    `SELECT call_id, attempt::text, cost_micro::text, charged_micro::text FROM usage ORDER BY id`,
  );
  return result.rows as Array<Record<string, string>>;
}

async function waitFor(condition: () => boolean, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!condition()) {
    if (Date.now() > deadline) {
      throw new Error('timed out waiting for a condition');
    }
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

describe('Worker', () => {
  it('runs a job end to end: claim, stream, record usage, finish', async () => {
    const [jobId] = await seed(1);
    const { worker, sink } = build();

    const stats = await worker.run();

    expect(stats).toMatchObject({ claimed: 1, succeeded: 1, failed: 0, abandoned: 0, stale: 0 });
    const job = await store.getJob(jobId as bigint);
    expect(job).toMatchObject({
      state: 'succeeded',
      attempt: 1,
      result: { outputs: ['Hello, world'] },
    });
    expect(await usageRows()).toEqual([
      { call_id: `job-${jobId}-a1-c1`, attempt: '1', cost_micro: '2500', charged_micro: '2500' },
    ]);
    expect(await store.getWallet('m1')).toEqual({
      memberId: 'm1',
      balanceMicro: BALANCE - 2500n,
      heldMicro: 0n,
    });
    expect(provider.requests[0]?.body).toEqual({
      jobId: String(jobId),
      attempt: 1,
      callId: `job-${jobId}-a1-c1`,
      prompt: `job ${jobId}`,
    });
    expect(provider.requests[0]?.accept).toBe('text/event-stream');
    expect(sink.records()).toEqual([
      expect.objectContaining({
        type: 'call_attempt',
        jobId: String(jobId),
        callId: `job-${jobId}-a1-c1`,
        attempt: 1,
        outcome: 'ok',
        costMicro: 2500,
      }),
    ]);
  });

  it('makes several calls under one budget and one callId sequence', async () => {
    const [jobId] = await seed(1);
    provider.enqueue(
      { kind: 'stream', chunks: ['one'], costMicro: 100 },
      { kind: 'json', text: 'two', costMicro: 200 },
    );
    const { worker } = build({ prompts: () => ['first', 'second'] });

    await worker.run();

    expect((await store.getJob(jobId as bigint))?.result).toEqual({ outputs: ['one', 'two'] });
    expect((await usageRows()).map((row) => [row['call_id'], row['charged_micro']])).toEqual([
      [`job-${jobId}-a1-c1`, '100'],
      [`job-${jobId}-a1-c2`, '200'],
    ]);
  });

  it('retries 429 and 5xx inside the job budget and still succeeds', async () => {
    const [jobId] = await seed(1);
    provider.enqueue(
      { kind: 'status', status: 429, retryAfter: 0 },
      { kind: 'status', status: 503 },
      { kind: 'truncate', chunks: ['par'] },
    );
    const { worker, sink } = build({ maxAttemptsPerJob: 4 });

    const stats = await worker.run();

    expect(stats.succeeded).toBe(1);
    expect(provider.requestCount).toBe(4);
    expect(sink.records().map((record) => record['outcome'])).toEqual([
      'rate_limited',
      'server_error',
      'stream_truncated',
      'ok',
    ]);
    expect((await usageRows()).length).toBe(1);
    expect((await store.getJob(jobId as bigint))?.state).toBe('succeeded');
  });

  it('keeps a long job alive by renewing its lease', async () => {
    const [jobId] = await seed(1);
    // About 1.4s of streaming against a 300ms lease: it survives only if the lease is renewed.
    provider.enqueue({
      kind: 'stream',
      chunks: Array.from({ length: 8 }, (_, i) => `part${i} `),
      chunkDelayMs: 175,
      costMicro: 4000,
    });
    const { worker } = build({ leaseMs: 300 });

    const claims: Array<bigint | null> = [];
    const intruder = setInterval(() => {
      void store.claimJob(300).then((claimed) => claims.push(claimed?.jobId ?? null));
    }, 40);
    let stats: WorkerStats;
    try {
      stats = await worker.run();
    } finally {
      clearInterval(intruder);
    }

    expect(stats).toMatchObject({ succeeded: 1, stale: 0 });
    expect(claims.length).toBeGreaterThan(10);
    expect(claims.every((claimed) => claimed === null)).toBe(true);
    expect(await store.getJob(jobId as bigint)).toMatchObject({ state: 'succeeded', attempt: 1 });
  });

  it('aborts the in-flight call, cleanly, when the lease turns out to be stale', async () => {
    const [jobId] = await seed(1);
    provider.enqueue({ kind: 'stall', keepAliveEveryMs: 50 });
    // Another claim takes over the job while the stream is open.
    provider.onStreamStart(() => {
      void pool.query('UPDATE job SET attempt = attempt + 1');
    });
    const ends: string[] = [];
    const { worker, sink } = build({
      leaseMs: 300,
      onJobEnd: (event) => {
        ends.push(event.end);
        worker.stop();
      },
    });

    const startedAt = Date.now();
    const stats = await worker.run();

    // The stall would run until the 5s idle timeout; the renewal notices within a lease/3 or so.
    expect(Date.now() - startedAt).toBeLessThan(2000);
    expect(ends).toEqual(['stale']);
    expect(stats).toMatchObject({ claimed: 1, stale: 1, succeeded: 0, failed: 0 });
    expect(sink.records().map((record) => record['outcome'])).toEqual(['aborted']);
    await waitFor(() => provider.abortedResponses === 1);
    expect(provider.requestCount).toBe(1);
    expect(await store.getJob(jobId as bigint)).toMatchObject({ state: 'running', attempt: 2 });
    expect(await usageRows()).toEqual([]);
  });

  it('fails the job when its retry budget runs out, and absorbs nothing it did not use', async () => {
    const [jobId] = await seed(1);
    provider.setHandler(() => ({ kind: 'status', status: 500 }));
    const { worker, breaker } = build({ maxAttemptsPerJob: 2 });

    const stats = await worker.run();

    expect(stats).toMatchObject({ failed: 1, succeeded: 0 });
    expect(provider.requestCount).toBe(2);
    expect(breaker.state).toBe('closed');
    expect(await store.getJob(jobId as bigint)).toMatchObject({
      state: 'failed',
      failure: 'gateway:server_error',
    });
    expect(await store.getWallet('m1')).toMatchObject({ balanceMicro: BALANCE, heldMicro: 0n });
  });

  it('leaves a job unfinished, not failed, when the breaker refuses its call', async () => {
    const [jobId] = await seed(1);
    provider.setHandler(() => ({ kind: 'status', status: 500 }));
    const { worker, breaker } = build(
      { maxAttemptsPerJob: 5 },
      { errorThreshold: 1, refusingCooldownMs: 60_000 },
    );

    const stats = await worker.run();

    expect(stats).toMatchObject({ abandoned: 1, failed: 0, succeeded: 0 });
    expect(provider.requestCount).toBe(1);
    expect(breaker.state).toBe('open_refusing');
    expect(await store.getJob(jobId as bigint)).toMatchObject({ state: 'running', attempt: 1 });
  });

  it('gives each claim a new retry budget, so a job can send more than one budget allows', async () => {
    const [jobId] = await seed(1, 3);
    provider.setHandler(() => ({ kind: 'status', status: 503 }));
    const { worker, sink } = build(
      { maxAttemptsPerJob: 4, leaseMs: 400, exitWhenIdle: false },
      // Longer than the 20 ms backoff and shorter than the lease, so every claim after the first gets
      // exactly one try.
      { errorThreshold: 3, refusingCooldownMs: 200 },
    );

    const running = worker.run();
    while ((await store.getJob(jobId as bigint))?.state !== 'failed') {
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    worker.stop();
    await running;

    const claims = sink.lines
      .map((line) => JSON.parse(line) as { type: string; attempt: number; outcome: string })
      .filter((line) => line.type === 'call_attempt' && line.outcome !== 'breaker_refused')
      .map((line) => line.attempt);
    // Three failures open the breaker, which refuses the fourth try. Each later claim gets its probe.
    expect(claims).toEqual([1, 1, 1, 2, 3]);
    expect(provider.requestCount).toBe(5);
    expect(await store.getJob(jobId as bigint)).toMatchObject({ failure: 'lease_expired' });
  });

  it('logs a guess for a stream that was cut off, and never charges it to the user', async () => {
    await seed(1);
    provider.enqueue(
      { kind: 'stall', chunks: ['half an answer'], keepAliveEveryMs: 10 },
      { kind: 'truncate', chunks: ['half again'] },
      { kind: 'stream', chunks: ['done'], costMicro: 700n },
    );
    const { worker, sink } = build({}, { idleTimeoutMs: 100, estimateInputCostMicro: () => 40n });

    await worker.run();

    const attempts = sink.lines
      .map((line) => JSON.parse(line) as Record<string, unknown>)
      .filter((line) => line['type'] === 'call_attempt')
      .map((line) => [line['outcome'], line['costMicro'], line['estimatedCostMicro']]);
    expect(attempts).toEqual([
      ['idle_timeout', 0, 40],
      ['stream_truncated', 0, 40],
      ['ok', 700, null],
    ]);
    expect(await usageRows()).toEqual([
      expect.objectContaining({ cost_micro: '700', charged_micro: '700' }),
    ]);
  });

  it('shares one circuit breaker between concurrent jobs', async () => {
    const ids = await seed(4);
    let throttlesLeft = 3;
    provider.setHandler(() => {
      if (throttlesLeft > 0) {
        throttlesLeft -= 1;
        return { kind: 'status', status: 429, retryAfter: '0' };
      }
      return { kind: 'stream', chunkDelayMs: 10 };
    });
    const { worker, sink } = build(
      { concurrency: 4, maxAttemptsPerJob: 5, baseBackoffMs: 10, maxBackoffMs: 40 },
      { throttleThreshold: 2, pacingCooldownMs: 60 },
    );

    const stats = await worker.run();

    expect(stats).toMatchObject({ claimed: 4, succeeded: 4 });
    const transitions = sink.lines
      .map((line) => JSON.parse(line) as { type: string; to?: string })
      .filter((r) => r.type === 'breaker_transition');
    expect(transitions.some((t) => t.to === 'open_pacing')).toBe(true);
    expect(new Set((await usageRows()).map((row) => row['call_id'])).size).toBe(4);
    for (const id of ids) {
      expect((await store.getJob(id))?.state).toBe('succeeded');
    }
  });

  it('does not treat a claimJob database error as idle under exitWhenIdle', async () => {
    const [jobId] = await seed(1);
    let failOnce = true;
    const realClaim = store.claimJob.bind(store);
    const flakyStore = Object.create(store) as RuntimeStore;
    flakyStore.claimJob = async (leaseMs, now) => {
      if (failOnce) {
        failOnce = false;
        throw new Error('transient db outage');
      }
      return realClaim(leaseMs, now);
    };
    const recorded: unknown[] = [];
    const { worker } = build({
      store: flakyStore,
      exitWhenIdle: true,
      pollMs: 10,
      onError: (err) => recorded.push(err),
    });

    const stats = await worker.run();

    expect(recorded).toHaveLength(1);
    expect(stats).toMatchObject({ claimed: 1, succeeded: 1 });
    expect((await store.getJob(jobId as bigint))?.state).toBe('succeeded');
  });
});

describe('worker-cli.js', () => {
  const dirs: string[] = [];
  afterEach(() => {
    for (const dir of dirs.splice(0)) {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  function run(args: string[], onSpawn?: (pid: number) => void) {
    const child = spawn(process.execPath, [CLI, ...args], { stdio: ['ignore', 'pipe', 'pipe'] });
    let stdout = '';
    let stderr = '';
    child.stdout.on('data', (chunk: Buffer) => (stdout += chunk.toString()));
    child.stderr.on('data', (chunk: Buffer) => (stderr += chunk.toString()));
    if (child.pid !== undefined) {
      onSpawn?.(child.pid);
    }
    const exited = new Promise<{ code: number | null; stdout: string; stderr: string }>(
      (resolve) => {
        child.once('close', (code) => resolve({ code, stdout, stderr }));
      },
    );
    return { child, exited };
  }

  const baseArgs = (): string[] => [
    '--database-url',
    databaseUrl,
    '--provider-url',
    provider.url,
    '--poll-ms',
    '10',
    '--lease-ms',
    '2000',
  ];

  it('processes queued jobs against the scripted provider and writes valid JSONL to --log', async () => {
    const ids = await seed(4);
    const dir = mkdtempSync(path.join(tmpdir(), 'worker-cli-'));
    dirs.push(dir);
    const log = path.join(dir, 'records.jsonl');

    const { exited } = run([...baseArgs(), '--exit-when-idle', '--concurrency', '2', '--log', log]);
    const result = await exited;

    expect(result).toMatchObject({ code: 0, stderr: '', stdout: '' });
    for (const id of ids) {
      expect(await store.getJob(id)).toMatchObject({ state: 'succeeded', attempt: 1 });
    }
    const lines = readFileSync(log, 'utf8').trimEnd().split('\n');
    const records = lines.map((line) => JSON.parse(line) as Record<string, unknown>);
    expect(records).toHaveLength(4);
    for (const record of records) {
      expect(record).toMatchObject({
        type: 'call_attempt',
        outcome: 'ok',
        costMicro: 2500,
        attempt: 1,
      });
      expect(record).not.toHaveProperty('breaker');
    }
    expect(new Set(records.map((record) => record['jobId']))).toEqual(new Set(ids.map(String)));
    expect(provider.requestCount).toBe(4);
    expect((await usageRows()).every((row) => row['charged_micro'] === '2500')).toBe(true);
  });

  it('writes the records to stdout without --log, and breaker transitions on their own lines', async () => {
    await seed(1);
    provider.setHandler(() => ({ kind: 'status', status: 500 }));

    const { exited } = run([
      ...baseArgs(),
      '--exit-when-idle',
      '--error-threshold',
      '2',
      '--max-attempts-per-job',
      '5',
      '--base-backoff-ms',
      '1',
      '--refusing-cooldown-ms',
      '60000',
    ]);
    const result = await exited;

    expect(result.code).toBe(0);
    const records = result.stdout
      .trimEnd()
      .split('\n')
      .map((line) => JSON.parse(line) as Record<string, unknown>);
    expect(records.map((record) => record['type'])).toEqual([
      'call_attempt',
      'call_attempt',
      'breaker_transition',
      'call_attempt',
    ]);
    expect(records.map((record) => record['outcome'])).toEqual([
      'server_error',
      'server_error',
      undefined,
      'breaker_refused',
    ]);
    expect(records[2]).toMatchObject({ from: 'closed', to: 'open_refusing' });
  });

  it('on SIGTERM finishes the job in flight and exits 0', async () => {
    const [jobId] = await seed(1);
    provider.enqueue({ kind: 'stream', chunks: ['a', 'b', 'c', 'd'], chunkDelayMs: 100 });
    let pid = 0;
    provider.onStreamStart(() => {
      process.kill(pid, 'SIGTERM');
    });

    const { exited } = run(baseArgs(), (childPid) => {
      pid = childPid;
    });
    const result = await exited;

    expect(result).toMatchObject({ code: 0, stderr: '' });
    expect(await store.getJob(jobId as bigint)).toMatchObject({ state: 'succeeded', attempt: 1 });
  });

  it('rejects missing and invalid options with exit code 2', async () => {
    const missing = await run(['--database-url', databaseUrl]).exited;
    expect(missing.code).toBe(2);
    expect(missing.stderr).toContain('--provider-url is required');

    const invalid = await run([...baseArgs(), '--lease-ms', 'soon']).exited;
    expect(invalid.code).toBe(2);
    expect(invalid.stderr).toContain('--lease-ms must be an integer');
  });

  it('is built into dist/', () => {
    expect(statSync(CLI).isFile()).toBe(true);
  });
});
