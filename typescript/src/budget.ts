import type { Clock } from './clock.js';

export interface RetryBudgetConfig {
  /** Total provider attempts allowed across the whole job (at least 1). */
  maxAttempts: number;
  /** Absolute `clock.now()` cutoff for the job. */
  jobDeadlineMs?: number | undefined;
  baseBackoffMs?: number | undefined;
  maxBackoffMs?: number | undefined;
  /** Maps the computed backoff to the delay actually used. Defaults to the identity. */
  jitter?: ((delayMs: number) => number) | undefined;
}

export type RetryDecision =
  { kind: 'wait'; delayMs: number } | { kind: 'exhausted' } | { kind: 'job_deadline' };

const HTTP_DATE_LIKE = /[A-Za-z]/;

/**
 * Parses an HTTP `Retry-After` value, which is either whole seconds or an HTTP date, into a delay
 * in milliseconds from `nowMs`. Returns `undefined` for a missing or unparseable value. A date in
 * the past gives `0`.
 */
export function parseRetryAfterMs(
  headerValue: string | null | undefined,
  nowMs: number,
): number | undefined {
  if (headerValue === null || headerValue === undefined) {
    return undefined;
  }
  const value = headerValue.trim();
  if (/^\d+$/.test(value)) {
    return Number(value) * 1000;
  }
  if (HTTP_DATE_LIKE.test(value)) {
    const at = Date.parse(value);
    if (Number.isFinite(at)) {
      return Math.max(0, at - nowMs);
    }
  }
  return undefined;
}

/**
 * The attempts one job may make. A single instance is shared by every call of the job, so a retry
 * at one layer uses up the same allowance as a retry at another and the two cannot multiply.
 */
export class RetryBudget {
  readonly maxAttempts: number;
  readonly jobDeadlineMs: number | undefined;
  private readonly baseBackoffMs: number;
  private readonly maxBackoffMs: number;
  private readonly jitter: (delayMs: number) => number;
  private used = 0;
  private failures = 0;

  constructor(
    config: RetryBudgetConfig,
    private readonly clock: Clock,
  ) {
    if (!Number.isInteger(config.maxAttempts) || config.maxAttempts < 1) {
      throw new RangeError(`maxAttempts must be an integer >= 1, got ${config.maxAttempts}`);
    }
    this.maxAttempts = config.maxAttempts;
    this.jobDeadlineMs = config.jobDeadlineMs;
    this.baseBackoffMs = config.baseBackoffMs ?? 100;
    this.maxBackoffMs = config.maxBackoffMs ?? 2000;
    this.jitter = config.jitter ?? ((delayMs) => delayMs);
  }

  get attemptsUsed(): number {
    return this.used;
  }

  get attemptsRemaining(): number {
    return Math.max(0, this.maxAttempts - this.used);
  }

  /** Consecutive failed attempts since the last success. Drives the exponential backoff. */
  get consecutiveFailures(): number {
    return this.failures;
  }

  deadlinePassed(): boolean {
    return this.jobDeadlineMs !== undefined && this.clock.now() >= this.jobDeadlineMs;
  }

  /** Takes one attempt. Returns false, and takes nothing, when none are left. */
  tryConsume(): boolean {
    if (this.used >= this.maxAttempts) {
      return false;
    }
    this.used += 1;
    return true;
  }

  recordSuccess(): void {
    this.failures = 0;
  }

  /**
   * Decides what follows a retryable failure. It counts the failure, then answers in this order:
   * out of attempts ends the call; a delay that reaches the job deadline ends the call as
   * `job_deadline` without waiting; otherwise the caller waits `delayMs`.
   */
  onRetryableFailure(retryAfterMs?: number): RetryDecision {
    this.failures += 1;
    if (this.used >= this.maxAttempts) {
      return { kind: 'exhausted' };
    }
    const delayMs =
      retryAfterMs ??
      Math.max(
        0,
        this.jitter(
          Math.min(this.maxBackoffMs, this.baseBackoffMs * 2 ** Math.max(0, this.failures - 1)),
        ),
      );
    if (this.jobDeadlineMs !== undefined && this.clock.now() + delayMs >= this.jobDeadlineMs) {
      return { kind: 'job_deadline' };
    }
    return { kind: 'wait', delayMs };
  }
}
