import { RetryBudget } from './budget.js';
import { RealClock } from './clock.js';
import type { Clock, TimerHandle } from './clock.js';
import type { CircuitBreaker } from './breaker.js';
import type { ModelGateway } from './gateway.js';
import type { RuntimeStore } from './store.js';
import type { ClaimedJob } from './types.js';

export interface WorkerOptions {
  store: RuntimeStore;
  /** Its circuit breaker is shared by every job this worker runs. */
  gateway: ModelGateway;
  clock?: Clock | undefined;
  /** How long a claim or renewal keeps a job. Default 3000. */
  leaseMs?: number | undefined;
  /** Provider attempts one claim of a job may make, across all of its calls. Default 4. */
  maxAttemptsPerJob?: number | undefined;
  /** Optional deadline for one job attempt, counted from its claim. */
  jobTimeoutMs?: number | undefined;
  baseBackoffMs?: number | undefined;
  maxBackoffMs?: number | undefined;
  jitter?: ((delayMs: number) => number) | undefined;
  /** How long to sleep when no job is claimable. Default 25. */
  pollMs?: number | undefined;
  /** Jobs run at once inside this worker. Default 1. */
  concurrency?: number | undefined;
  /** Stop once nothing is claimable and no job is running. */
  exitWhenIdle?: boolean | undefined;
  /** The prompt of each model call the job makes, in order. Default: one call. */
  prompts?: ((job: ClaimedJob) => string[]) | undefined;
  onError?: ((error: unknown, context: string) => void) | undefined;
  onJobEnd?: ((event: JobEndEvent) => void) | undefined;
}

export type JobEnd = 'succeeded' | 'failed' | 'abandoned' | 'stale';

export interface JobEndEvent {
  jobId: bigint;
  attempt: number;
  end: JobEnd;
  /** The failure text for `failed`, or why the job was left for another claim for `abandoned`. */
  detail: string | null;
}

export interface WorkerStats {
  claimed: number;
  succeeded: number;
  failed: number;
  /** Left unfinished, so its lease runs out and it is claimed again. */
  abandoned: number;
  /** The lease or attempt was lost to another claim. */
  stale: number;
  swept: number;
}

/**
 * Claims jobs and runs each one through the gateway:
 * claim, renew the lease while the job runs, call the model with one retry budget for the whole claim,
 * record the usage of every call, finish.
 *
 * Failures that say something about the job fail it. A call the breaker refuses, a worker that is
 * shut down, and an error in the store leave the job unfinished instead: nothing is lost, and the
 * lease runs out and another claim picks it up.
 */
export class Worker {
  private readonly store: RuntimeStore;
  private readonly gateway: ModelGateway;
  private readonly clock: Clock;
  private readonly leaseMs: number;
  private readonly maxAttemptsPerJob: number;
  private readonly jobTimeoutMs: number | undefined;
  private readonly baseBackoffMs: number | undefined;
  private readonly maxBackoffMs: number | undefined;
  private readonly jitter: ((delayMs: number) => number) | undefined;
  private readonly pollMs: number;
  private readonly concurrency: number;
  private readonly exitWhenIdle: boolean;
  private readonly prompts: (job: ClaimedJob) => string[];
  private readonly onError: (error: unknown, context: string) => void;
  private readonly onJobEnd: ((event: JobEndEvent) => void) | undefined;

  private readonly stopController = new AbortController();
  private readonly abortController = new AbortController();
  private busyLoops = 0;
  private readonly counts: WorkerStats = {
    claimed: 0,
    succeeded: 0,
    failed: 0,
    abandoned: 0,
    stale: 0,
    swept: 0,
  };

  constructor(options: WorkerOptions) {
    this.store = options.store;
    this.gateway = options.gateway;
    this.clock = options.clock ?? new RealClock();
    this.leaseMs = options.leaseMs ?? 3000;
    this.maxAttemptsPerJob = options.maxAttemptsPerJob ?? 4;
    this.jobTimeoutMs = options.jobTimeoutMs;
    this.baseBackoffMs = options.baseBackoffMs;
    this.maxBackoffMs = options.maxBackoffMs;
    this.jitter = options.jitter;
    this.pollMs = options.pollMs ?? 25;
    this.concurrency = options.concurrency ?? 1;
    this.exitWhenIdle = options.exitWhenIdle ?? false;
    this.prompts = options.prompts ?? ((job) => [`job ${job.jobId}`]);
    this.onError = options.onError ?? (() => undefined);
    this.onJobEnd = options.onJobEnd;
    if (!Number.isInteger(this.concurrency) || this.concurrency < 1) {
      throw new RangeError(`concurrency must be an integer >= 1, got ${this.concurrency}`);
    }
  }

  get breaker(): CircuitBreaker {
    return this.gateway.breaker;
  }

  get stats(): WorkerStats {
    return { ...this.counts };
  }

  /** Runs until stopped, or until idle when `exitWhenIdle` is set. */
  async run(): Promise<WorkerStats> {
    this.busyLoops = this.concurrency;
    await Promise.all(Array.from({ length: this.concurrency }, () => this.loop()));
    return this.stats;
  }

  /** Stops claiming. Jobs already running finish, and then `run()` resolves. */
  stop(): void {
    this.stopController.abort();
  }

  /** Stops claiming and aborts every running job's model call. Those jobs are left unfinished. */
  abort(): void {
    this.stopController.abort();
    this.abortController.abort();
  }

  private get stopping(): boolean {
    return this.stopController.signal.aborted;
  }

  private async loop(): Promise<void> {
    while (!this.stopping) {
      let job: ClaimedJob | null = null;
      let claimFailed = false;
      try {
        job = await this.store.claimJob(this.leaseMs);
      } catch (error) {
        claimFailed = true;
        this.onError(error, 'claimJob');
      }
      if (job !== null) {
        this.counts.claimed += 1;
        await this.processJob(job);
        continue;
      }
      if (claimFailed) {
        // A database error is not an empty queue: keep polling until stopped or recovered.
        try {
          await this.clock.sleep(this.pollMs, this.stopController.signal);
        } catch {
          // Stopped while waiting.
        }
        continue;
      }
      await this.sweep();
      this.busyLoops -= 1;
      if (this.exitWhenIdle && this.busyLoops === 0) {
        this.stop();
        return;
      }
      try {
        await this.clock.sleep(this.pollMs, this.stopController.signal);
      } catch {
        // Stopped while waiting.
      }
      this.busyLoops += 1;
    }
  }

  /** Fails jobs that are out of attempts and whose lease ran out. One job per transaction. */
  private async sweep(): Promise<void> {
    try {
      while (!this.stopping && (await this.store.sweepJob()) !== null) {
        this.counts.swept += 1;
      }
    } catch (error) {
      this.onError(error, 'sweepJob');
    }
  }

  private async processJob(job: ClaimedJob): Promise<void> {
    const controller = new AbortController();
    const onWorkerAbort = (): void => controller.abort();
    this.abortController.signal.addEventListener('abort', onWorkerAbort, { once: true });
    if (this.abortController.signal.aborted) {
      controller.abort();
    }

    let stale = false;
    let renewing = true;
    let renewTimer: TimerHandle | undefined;
    let renewal: Promise<void> = Promise.resolve();
    const renewEveryMs = Math.max(10, Math.floor(this.leaseMs / 3));
    const scheduleRenewal = (): void => {
      renewTimer = this.clock.setTimeout(() => {
        renewal = renew();
      }, renewEveryMs);
    };
    const renew = async (): Promise<void> => {
      try {
        const result = await this.store.renewLease(job.jobId, job.attempt, this.leaseMs);
        if (result.status === 'stale') {
          stale = true;
          controller.abort();
          return;
        }
      } catch (error) {
        // A failed renewal is not a lost lease: keep trying until it runs out.
        this.onError(error, 'renewLease');
      }
      if (renewing) {
        scheduleRenewal();
      }
    };
    scheduleRenewal();

    let end: JobEnd;
    let detail: string | null = null;
    try {
      ({ end, detail } = await this.runCalls(job, controller.signal, () => stale));
    } catch (error) {
      this.onError(error, `job ${job.jobId}`);
      end = 'abandoned';
      detail = error instanceof Error ? error.message : String(error);
    } finally {
      renewing = false;
      renewTimer?.cancel();
      this.abortController.signal.removeEventListener('abort', onWorkerAbort);
    }
    await renewal;
    // A finished job also reads as stale to a renewal that raced the finish, so only an
    // unfinished job is reclassified.
    if (stale && end === 'abandoned') {
      end = 'stale';
    }

    this.counts[end] += 1;
    this.onJobEnd?.({ jobId: job.jobId, attempt: job.attempt, end, detail });
  }

  private async runCalls(
    job: ClaimedJob,
    signal: AbortSignal,
    isStale: () => boolean,
  ): Promise<{ end: JobEnd; detail: string | null }> {
    const budget = new RetryBudget(
      {
        maxAttempts: this.maxAttemptsPerJob,
        jobDeadlineMs:
          this.jobTimeoutMs === undefined ? undefined : this.clock.now() + this.jobTimeoutMs,
        baseBackoffMs: this.baseBackoffMs,
        maxBackoffMs: this.maxBackoffMs,
        jitter: this.jitter,
      },
      this.clock,
    );

    const outputs: string[] = [];
    let callIndex = 0;
    for (const prompt of this.prompts(job)) {
      callIndex += 1;
      const callId = `job-${job.jobId}-a${job.attempt}-c${callIndex}`;
      const result = await this.gateway.call({
        jobId: job.jobId.toString(),
        attempt: job.attempt,
        callId,
        prompt,
        budget,
        signal,
      });
      if (!result.ok) {
        if (isStale()) {
          return { end: 'stale', detail: 'lease lost' };
        }
        if (result.outcome === 'aborted' || result.outcome === 'breaker_refused') {
          return { end: 'abandoned', detail: result.outcome };
        }
        return this.finish(job, { succeeded: false, failure: `gateway:${result.outcome}` });
      }
      // Money was spent even if the lease was lost meanwhile, so the cost is always recorded.
      await this.store.recordUsage(job.jobId, job.attempt, callId, result.response.costMicro);
      outputs.push(result.response.text);
    }
    return this.finish(job, { succeeded: true, result: { outputs } });
  }

  private async finish(
    job: ClaimedJob,
    outcome: { succeeded: true; result: unknown } | { succeeded: false; failure: string },
  ): Promise<{ end: JobEnd; detail: string | null }> {
    const result = await this.store.finishJob(job.jobId, job.attempt, outcome);
    if (result.status === 'stale') {
      return { end: 'stale', detail: 'finish was stale' };
    }
    return outcome.succeeded
      ? { end: 'succeeded', detail: null }
      : { end: 'failed', detail: outcome.failure };
  }
}
