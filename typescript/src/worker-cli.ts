#!/usr/bin/env node
import { parseArgs } from 'node:util';
import { CircuitBreaker } from './breaker.js';
import { RealClock } from './clock.js';
import { FetchTransport, ModelGateway } from './gateway.js';
import { JsonlFileSink, StreamSink } from './telemetry.js';
import type { RecordSink } from './telemetry.js';
import { createPool, RuntimeStore } from './store.js';
import { Worker } from './worker.js';

const USAGE = `usage: worker-cli --provider-url <url> [options]

  --database-url <url>        PostgreSQL URL (default: $DATABASE_URL)
  --provider-url <url>        model provider base URL (required)
  --lease-ms <int>            job lease length (default 3000)
  --idle-timeout-ms <int>     abort a call after this long without content (default 5000)
  --input-estimate-micro <n>  log this as the input cost of a call that was cut off (default: none)
  --max-attempts-per-job <n>  provider attempts per claim of a job (default 4)
  --job-timeout-ms <int>      deadline for one job attempt (default: none)
  --throttle-threshold <n>    consecutive 429s that open the breaker in pacing mode (default 3)
  --error-threshold <n>       consecutive server failures that open it in refusing mode (default 3)
  --pacing-cooldown-ms <int>  (default 500)
  --refusing-cooldown-ms <int> (default 1000)
  --base-backoff-ms <int>     (default 100)
  --max-backoff-ms <int>      (default 2000)
  --poll-ms <int>             sleep when no job is claimable (default 25)
  --concurrency <n>           jobs at once, sharing one breaker (default 1)
  --exit-when-idle            exit 0 once nothing is claimable and no job is running
  --log <path>                append JSONL records to this file (default: stdout)
`;

class UsageError extends Error {}

const OPTIONS = {
  'database-url': { type: 'string' },
  'provider-url': { type: 'string' },
  'lease-ms': { type: 'string' },
  'idle-timeout-ms': { type: 'string' },
  'input-estimate-micro': { type: 'string' },
  'max-attempts-per-job': { type: 'string' },
  'job-timeout-ms': { type: 'string' },
  'throttle-threshold': { type: 'string' },
  'error-threshold': { type: 'string' },
  'pacing-cooldown-ms': { type: 'string' },
  'refusing-cooldown-ms': { type: 'string' },
  'base-backoff-ms': { type: 'string' },
  'max-backoff-ms': { type: 'string' },
  'poll-ms': { type: 'string' },
  concurrency: { type: 'string' },
  'exit-when-idle': { type: 'boolean' },
  log: { type: 'string' },
  help: { type: 'boolean' },
} as const;

type Values = ReturnType<typeof parseArgs<{ options: typeof OPTIONS }>>['values'];

function integer(values: Values, name: keyof typeof OPTIONS, min: number): number | undefined {
  const raw = values[name];
  if (raw === undefined || typeof raw !== 'string') {
    return undefined;
  }
  if (!/^\d+$/.test(raw) || Number(raw) < min) {
    throw new UsageError(`--${name} must be an integer >= ${min}, got ${JSON.stringify(raw)}`);
  }
  return Number(raw);
}

async function main(): Promise<number> {
  let values: Values;
  try {
    values = parseArgs({ options: OPTIONS, strict: true, allowPositionals: false }).values;
  } catch (error) {
    throw new UsageError(error instanceof Error ? error.message : String(error));
  }
  if (values.help === true) {
    process.stdout.write(USAGE);
    return 0;
  }

  const providerUrl = values['provider-url'];
  if (providerUrl === undefined || providerUrl === '') {
    throw new UsageError('--provider-url is required');
  }
  const databaseUrl = values['database-url'] ?? process.env['DATABASE_URL'];
  if (databaseUrl === undefined || databaseUrl === '') {
    throw new UsageError('--database-url or DATABASE_URL is required');
  }

  const throttleThreshold = integer(values, 'throttle-threshold', 1);
  const errorThreshold = integer(values, 'error-threshold', 1);
  const pacingCooldownMs = integer(values, 'pacing-cooldown-ms', 0);
  const refusingCooldownMs = integer(values, 'refusing-cooldown-ms', 0);
  const idleTimeoutMs = integer(values, 'idle-timeout-ms', 1);
  const inputEstimateMicro = integer(values, 'input-estimate-micro', 0);
  const leaseMs = integer(values, 'lease-ms', 1);
  const maxAttemptsPerJob = integer(values, 'max-attempts-per-job', 1);
  const jobTimeoutMs = integer(values, 'job-timeout-ms', 1);
  const baseBackoffMs = integer(values, 'base-backoff-ms', 0);
  const maxBackoffMs = integer(values, 'max-backoff-ms', 0);
  const pollMs = integer(values, 'poll-ms', 1);
  const concurrency = integer(values, 'concurrency', 1);

  const logPath = values.log;
  const fileSink = logPath === undefined ? undefined : new JsonlFileSink(logPath);
  const sink: RecordSink = fileSink ?? new StreamSink(process.stdout);

  const clock = new RealClock();
  const breaker = new CircuitBreaker({
    clock,
    sink,
    throttleThreshold,
    errorThreshold,
    pacingCooldownMs,
    refusingCooldownMs,
  });
  const gateway = new ModelGateway({
    transport: new FetchTransport(providerUrl),
    clock,
    breaker,
    sink,
    idleTimeoutMs,
    // The scripted provider's prices are made up, so a flat guess does. A real one would count tokens.
    estimateInputCostMicro:
      inputEstimateMicro === undefined ? undefined : () => BigInt(inputEstimateMicro),
  });
  const store = new RuntimeStore(createPool(databaseUrl));
  const worker = new Worker({
    store,
    gateway,
    clock,
    leaseMs,
    maxAttemptsPerJob,
    jobTimeoutMs,
    baseBackoffMs,
    maxBackoffMs,
    pollMs,
    concurrency,
    exitWhenIdle: values['exit-when-idle'] === true,
    onError: (error, context) => {
      process.stderr.write(
        `worker error (${context}): ${error instanceof Error ? error.message : String(error)}\n`,
      );
    },
  });

  // First signal: finish the jobs in flight and exit. Second: abort them and exit.
  let signals = 0;
  const onSignal = (): void => {
    signals += 1;
    if (signals === 1) {
      worker.stop();
    } else {
      worker.abort();
    }
  };
  process.on('SIGTERM', onSignal);
  process.on('SIGINT', onSignal);

  try {
    await worker.run();
  } finally {
    process.off('SIGTERM', onSignal);
    process.off('SIGINT', onSignal);
    fileSink?.close();
    await store.close();
  }
  return 0;
}

main().then(
  (code) => {
    process.exitCode = code;
  },
  (error: unknown) => {
    const message = error instanceof Error ? error.message : String(error);
    process.stderr.write(`${message}\n`);
    if (error instanceof UsageError) {
      process.stderr.write(`\n${USAGE}`);
    }
    process.exitCode = error instanceof UsageError ? 2 : 1;
  },
);
