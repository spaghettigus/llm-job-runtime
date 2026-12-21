import type { Clock, TimerHandle } from './clock.js';
import { emitRecord } from './telemetry.js';
import type { BreakerState, BreakerTransitionRecord, RecordSink } from './telemetry.js';

export type { BreakerState } from './telemetry.js';

/**
 * What an attempt showed about the service. `neutral` covers outcomes that say nothing about it
 * (`job_deadline`, `aborted`, `client_error`) and never moves the breaker.
 */
export type BreakerOutcome = 'ok' | 'rate_limited' | 'server_failure' | 'neutral';

export interface CircuitBreakerOptions {
  clock: Clock;
  /** Consecutive `rate_limited` outcomes that open the breaker in pacing mode. Default 3. */
  throttleThreshold?: number | undefined;
  /** Consecutive server failures that open the breaker in refusing mode. Default 3. */
  errorThreshold?: number | undefined;
  pacingCooldownMs?: number | undefined;
  refusingCooldownMs?: number | undefined;
  /** Receives a `breaker_transition` line for every state change. */
  sink?: RecordSink | undefined;
  onTransition?: ((record: BreakerTransitionRecord) => void) | undefined;
}

/** Permission to make one provider attempt. Report its outcome exactly once with `release`. */
export interface BreakerTicket {
  /** True when this attempt is the single probe of a `half_open` breaker. */
  readonly probe: boolean;
  release(outcome: BreakerOutcome): void;
}

export type Admission =
  | { kind: 'admitted'; ticket: BreakerTicket }
  /** `open_refusing`, or `half_open` entered from it: fail now, with no provider call. */
  | { kind: 'refused' }
  /** The wait for a pacing cooldown or a probe would reach the caller's job deadline. */
  | { kind: 'job_deadline' }
  | { kind: 'aborted' };

export interface AcquireOptions {
  jobDeadlineMs?: number | undefined;
  signal?: AbortSignal | undefined;
}

type OpenMode = 'pacing' | 'refusing';

class Ticket implements BreakerTicket {
  settled = false;

  constructor(
    readonly probe: boolean,
    private readonly onRelease: (ticket: Ticket, outcome: BreakerOutcome) => void,
  ) {}

  release(outcome: BreakerOutcome): void {
    if (!this.settled) {
      this.settled = true;
      this.onRelease(this, outcome);
    }
  }
}

/**
 * Two-mode circuit breaker (`spec/gateway.md` section 5).
 *
 * Throttling opens it in `open_pacing`: callers wait out the cooldown and then wait behind one
 * probe. Server failures open it in `open_refusing`: callers fail at once. Every state change is
 * written to the sink as a `breaker_transition` record.
 */
export class CircuitBreaker {
  private readonly clock: Clock;
  private readonly throttleThreshold: number;
  private readonly errorThreshold: number;
  private readonly pacingCooldownMs: number;
  private readonly refusingCooldownMs: number;
  private readonly sink: RecordSink | undefined;
  private readonly onTransition: ((record: BreakerTransitionRecord) => void) | undefined;

  private current: BreakerState = 'closed';
  private openUntil = 0;
  private priorMode: OpenMode = 'pacing';
  private probeTicket: Ticket | null = null;
  private throttleCount = 0;
  private errorCount = 0;
  private readonly waiters = new Set<() => void>();

  constructor(options: CircuitBreakerOptions) {
    this.clock = options.clock;
    this.throttleThreshold = options.throttleThreshold ?? 3;
    this.errorThreshold = options.errorThreshold ?? 3;
    this.pacingCooldownMs = options.pacingCooldownMs ?? 500;
    this.refusingCooldownMs = options.refusingCooldownMs ?? 1000;
    this.sink = options.sink;
    this.onTransition = options.onTransition;
  }

  get state(): BreakerState {
    return this.current;
  }

  /** When the current open state may next admit a probe. Meaningful only while open. */
  get openUntilMs(): number {
    return this.openUntil;
  }

  get consecutiveThrottles(): number {
    return this.throttleCount;
  }

  get consecutiveServerFailures(): number {
    return this.errorCount;
  }

  /**
   * Asks to make a provider attempt. Resolves when the breaker lets the caller through, or with
   * the reason it will not. A refusal consumes nothing; the caller's retry budget is its own.
   */
  async acquire(options: AcquireOptions = {}): Promise<Admission> {
    const { jobDeadlineMs, signal } = options;
    for (;;) {
      if (signal?.aborted === true) {
        return { kind: 'aborted' };
      }
      const now = this.clock.now();
      if (jobDeadlineMs !== undefined && now >= jobDeadlineMs) {
        return { kind: 'job_deadline' };
      }
      switch (this.current) {
        case 'closed':
          return { kind: 'admitted', ticket: this.newTicket(false) };
        case 'open_refusing':
          if (now < this.openUntil) {
            return { kind: 'refused' };
          }
          return this.admitProbe('refusing');
        case 'open_pacing':
          if (now >= this.openUntil) {
            return this.admitProbe('pacing');
          }
          if (jobDeadlineMs !== undefined && this.openUntil >= jobDeadlineMs) {
            return { kind: 'job_deadline' };
          }
          await this.waitForChange(
            jobDeadlineMs === undefined ? this.openUntil : Math.min(this.openUntil, jobDeadlineMs),
            signal,
          );
          break;
        case 'half_open':
          if (this.priorMode === 'refusing') {
            return { kind: 'refused' };
          }
          if (jobDeadlineMs !== undefined && now >= jobDeadlineMs) {
            return { kind: 'job_deadline' };
          }
          await this.waitForChange(jobDeadlineMs, signal);
          break;
      }
    }
  }

  private admitProbe(mode: OpenMode): Admission {
    this.priorMode = mode;
    this.transition('half_open', 'cooldown_elapsed');
    const ticket = this.newTicket(true);
    this.probeTicket = ticket;
    return { kind: 'admitted', ticket };
  }

  private newTicket(probe: boolean): Ticket {
    return new Ticket(probe, (ticket, outcome) => this.settle(ticket, outcome));
  }

  private settle(ticket: Ticket, outcome: BreakerOutcome): void {
    if (ticket.probe) {
      if (this.probeTicket === ticket && this.current === 'half_open') {
        this.probeTicket = null;
        this.settleProbe(outcome);
      }
    } else if (this.current === 'closed') {
      this.settleClosed(outcome);
    }
    // An outcome from an attempt admitted before the breaker opened says nothing new: ignored.
  }

  private settleClosed(outcome: BreakerOutcome): void {
    switch (outcome) {
      case 'ok':
        this.resetCounters();
        break;
      case 'rate_limited':
        this.throttleCount += 1;
        this.errorCount = 0;
        if (this.throttleCount >= this.throttleThreshold) {
          this.open('open_pacing', 'rate_limited', this.pacingCooldownMs);
        }
        break;
      case 'server_failure':
        this.errorCount += 1;
        this.throttleCount = 0;
        if (this.errorCount >= this.errorThreshold) {
          this.open('open_refusing', 'server_failure', this.refusingCooldownMs);
        }
        break;
      case 'neutral':
        break;
    }
  }

  private settleProbe(outcome: BreakerOutcome): void {
    switch (outcome) {
      case 'ok':
        this.resetCounters();
        this.transition('closed', 'ok');
        break;
      case 'rate_limited':
        this.open('open_pacing', 'rate_limited', this.pacingCooldownMs);
        break;
      case 'server_failure':
        this.open('open_refusing', 'server_failure', this.refusingCooldownMs);
        break;
      case 'neutral':
        // Neither success nor failure: free the slot and let the next waiter probe at once.
        this.openUntil = this.clock.now();
        this.transition(this.priorMode === 'pacing' ? 'open_pacing' : 'open_refusing', 'neutral');
        break;
    }
  }

  private open(to: 'open_pacing' | 'open_refusing', reason: string, cooldownMs: number): void {
    this.resetCounters();
    this.openUntil = this.clock.now() + cooldownMs;
    this.transition(to, reason);
  }

  private resetCounters(): void {
    this.throttleCount = 0;
    this.errorCount = 0;
  }

  private transition(to: BreakerState, reason: string): void {
    const record: BreakerTransitionRecord = {
      type: 'breaker_transition',
      tsMs: this.clock.now(),
      from: this.current,
      to,
      reason,
    };
    this.current = to;
    if (this.sink !== undefined) {
      emitRecord(this.sink, record);
    }
    this.onTransition?.(record);
    this.wakeWaiters();
  }

  private wakeWaiters(): void {
    for (const wake of [...this.waiters]) {
      wake();
    }
  }

  /** Resolves on the next state change, at `wakeAtMs`, or when `signal` aborts. */
  private waitForChange(
    wakeAtMs: number | undefined,
    signal: AbortSignal | undefined,
  ): Promise<void> {
    return new Promise<void>((resolve) => {
      let timer: TimerHandle | undefined;
      const wake = (): void => {
        timer?.cancel();
        signal?.removeEventListener('abort', wake);
        this.waiters.delete(wake);
        resolve();
      };
      this.waiters.add(wake);
      if (wakeAtMs !== undefined) {
        timer = this.clock.setTimeout(wake, wakeAtMs - this.clock.now());
      }
      signal?.addEventListener('abort', wake, { once: true });
    });
  }
}
