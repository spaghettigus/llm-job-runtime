import { CircuitBreaker } from './breaker.js';
import type { BreakerOutcome } from './breaker.js';
import { parseRetryAfterMs } from './budget.js';
import type { RetryBudget } from './budget.js';
import type { Clock, TimerHandle } from './clock.js';
import { iterateBytes, parseJsonReply, parseSseStream } from './sse.js';
import type { ByteSource, ModelResponse } from './sse.js';
export { parseJsonReply } from './sse.js';
import { emitRecord } from './telemetry.js';
import type { CallAttemptRecord, CallOutcome, RecordSink } from './telemetry.js';

export interface TransportRequest {
  jobId: string;
  /** The job attempt number (the fencing token), not the provider attempt count. */
  attempt: number;
  callId: string;
  prompt: string;
  /** Sends `accept: text/event-stream` when true and `accept: application/json` when false. */
  stream: boolean;
  signal: AbortSignal;
}

export interface TransportResponse {
  status: number;
  headers: { get(name: string): string | null };
  body: ByteSource | null;
}

/** One HTTP exchange with the provider. Tests inject their own. */
export interface Transport {
  send(request: TransportRequest): Promise<TransportResponse>;
}

/** `POST <providerUrl>/v1/generate` over Node's `fetch`. */
export class FetchTransport implements Transport {
  private readonly endpoint: string;

  constructor(providerUrl: string) {
    this.endpoint = `${providerUrl.replace(/\/+$/, '')}/v1/generate`;
  }

  async send(request: TransportRequest): Promise<TransportResponse> {
    const response = await fetch(this.endpoint, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        accept: request.stream ? 'text/event-stream' : 'application/json',
      },
      body: JSON.stringify({
        jobId: request.jobId,
        attempt: request.attempt,
        callId: request.callId,
        prompt: request.prompt,
      }),
      signal: request.signal,
    });
    return { status: response.status, headers: response.headers, body: response.body };
  }
}

export interface ModelGatewayOptions {
  transport: Transport;
  clock: Clock;
  /** Shared by every call through this gateway. Defaults to a breaker with the spec defaults. */
  breaker?: CircuitBreaker | undefined;
  sink: RecordSink;
  /** No content for this long ends the attempt as `idle_timeout`. Default 5000. */
  idleTimeoutMs?: number | undefined;
  /** Ask for `text/event-stream` (default) or for a single JSON document. */
  stream?: boolean | undefined;
  /**
   * Guesses what a prompt's input costs, for calls that end before the provider says. Output can't be
   * guessed, because nobody knows how much was written. Without this, the log says null.
   */
  estimateInputCostMicro?: ((prompt: string) => bigint) | undefined;
}

export interface GatewayCall {
  jobId: string;
  /** The job attempt number. */
  attempt: number;
  callId: string;
  prompt: string;
  /** One budget for the whole claim; pass the same instance to every call made under it. */
  budget: RetryBudget;
  signal?: AbortSignal | undefined;
}

export type CallFailureOutcome = Exclude<CallOutcome, 'ok'> | 'budget_exhausted';

export type GatewayCallResult =
  | { ok: true; response: ModelResponse; attempts: number }
  | {
      ok: false;
      /** The last attempt's outcome, or why no attempt was made. */
      outcome: CallFailureOutcome;
      message: string;
      /** Provider attempts this call made. */
      attempts: number;
      /** True when the failure ended the call because the job had no attempts left. */
      budgetExhausted: boolean;
    };

type Cut = 'idle_timeout' | 'job_deadline' | 'aborted';

class CutError extends Error {
  constructor(readonly reason: Cut) {
    super(reason);
  }
}

interface Exchange {
  outcome: CallOutcome;
  response: ModelResponse | undefined;
  retryAfterMs: number | undefined;
  message: string;
}

interface AttemptResult extends Exchange {
  ttfcMs: number | null;
  latencyMs: number;
  /** The call may have cost money, and the provider never said how much. */
  costUnknown: boolean;
}

/** What `exchange` reports while it runs. */
interface Progress {
  /** The provider answered 200, so it has started work that it may bill for. */
  answered: () => void;
  content: (ms: number) => void;
}

const RETRYABLE: ReadonlySet<CallOutcome> = new Set([
  'rate_limited',
  'server_error',
  'stream_truncated',
  'idle_timeout',
]);

function breakerOutcome(outcome: CallOutcome): BreakerOutcome {
  switch (outcome) {
    case 'ok':
      return 'ok';
    case 'rate_limited':
      return 'rate_limited';
    case 'server_error':
    case 'stream_truncated':
    case 'idle_timeout':
      return 'server_failure';
    default:
      return 'neutral';
  }
}

function failed(outcome: CallOutcome, message: string, retryAfterMs?: number): Exchange {
  return { outcome, response: undefined, retryAfterMs, message };
}

async function readText(body: ByteSource): Promise<string> {
  const decoder = new TextDecoder('utf-8');
  let text = '';
  for await (const chunk of iterateBytes(body)) {
    text += decoder.decode(chunk, { stream: true });
  }
  return text + decoder.decode();
}

/**
 * Calls the model with streaming, an idle deadline, the claim's retry budget and the circuit breaker.
 * Every provider attempt writes one `call_attempt` record; an attempt the breaker refuses writes a
 * `breaker_refused` record and takes nothing from the budget.
 */
export class ModelGateway {
  readonly breaker: CircuitBreaker;
  private readonly transport: Transport;
  private readonly clock: Clock;
  private readonly sink: RecordSink;
  private readonly idleTimeoutMs: number;
  private readonly stream: boolean;
  private readonly estimateInputCostMicro: ((prompt: string) => bigint) | undefined;

  constructor(options: ModelGatewayOptions) {
    this.transport = options.transport;
    this.clock = options.clock;
    this.sink = options.sink;
    this.idleTimeoutMs = options.idleTimeoutMs ?? 5000;
    this.stream = options.stream ?? true;
    this.estimateInputCostMicro = options.estimateInputCostMicro;
    this.breaker =
      options.breaker ?? new CircuitBreaker({ clock: options.clock, sink: options.sink });
  }

  async call(call: GatewayCall): Promise<GatewayCallResult> {
    const { budget, signal } = call;
    let attempts = 0;
    let last: { outcome: CallFailureOutcome; message: string } | undefined;

    const stop = (
      outcome: CallFailureOutcome,
      message: string,
      budgetExhausted = false,
    ): GatewayCallResult => ({ ok: false, outcome, message, attempts, budgetExhausted });

    for (;;) {
      if (signal?.aborted === true) {
        return stop('aborted', 'the call was aborted');
      }
      if (budget.deadlinePassed()) {
        return stop('job_deadline', 'the job deadline has passed');
      }
      if (budget.attemptsRemaining === 0) {
        return last === undefined
          ? stop('budget_exhausted', 'the job has no attempts left', true)
          : stop(last.outcome, last.message, true);
      }

      const admission = await this.breaker.acquire({
        jobDeadlineMs: budget.jobDeadlineMs,
        signal,
      });
      if (admission.kind === 'refused') {
        this.emitAttempt(call, {
          outcome: 'breaker_refused',
          latencyMs: 0,
          ttfcMs: null,
          costUnknown: false,
        });
        return stop('breaker_refused', 'the circuit breaker is refusing calls');
      }
      if (admission.kind === 'job_deadline') {
        return stop('job_deadline', 'the job deadline would pass while waiting for the breaker');
      }
      if (admission.kind === 'aborted') {
        return stop('aborted', 'the call was aborted while waiting for the breaker');
      }
      const ticket = admission.ticket;

      if (!budget.tryConsume()) {
        // Another call of the job used the last attempt while this one waited at the breaker.
        ticket.release('neutral');
        return last === undefined
          ? stop('budget_exhausted', 'the job has no attempts left', true)
          : stop(last.outcome, last.message, true);
      }
      attempts += 1;

      let result: AttemptResult;
      try {
        result = await this.runAttempt(call);
      } catch (error) {
        ticket.release('neutral');
        throw error;
      }
      this.emitAttempt(call, result);
      ticket.release(breakerOutcome(result.outcome));

      if (result.outcome === 'ok' && result.response !== undefined) {
        budget.recordSuccess();
        return { ok: true, response: result.response, attempts };
      }
      const failure = result.outcome as CallFailureOutcome;
      last = { outcome: failure, message: result.message };
      if (!RETRYABLE.has(result.outcome)) {
        return stop(failure, result.message);
      }

      const decision = budget.onRetryableFailure(result.retryAfterMs);
      if (decision.kind === 'exhausted') {
        return stop(failure, result.message, true);
      }
      if (decision.kind === 'job_deadline') {
        return stop('job_deadline', 'the wait before the next attempt would pass the job deadline');
      }
      try {
        await this.clock.sleep(decision.delayMs, signal);
      } catch {
        return stop('aborted', 'the call was aborted while waiting to retry');
      }
    }
  }

  private emitAttempt(
    call: GatewayCall,
    result: Pick<AttemptResult, 'outcome' | 'latencyMs' | 'ttfcMs' | 'costUnknown'> & {
      response?: ModelResponse | undefined;
    },
  ): void {
    const record: CallAttemptRecord = {
      type: 'call_attempt',
      tsMs: this.clock.now(),
      jobId: call.jobId,
      callId: call.callId,
      attempt: call.attempt,
      latencyMs: result.latencyMs,
      ttfcMs: result.ttfcMs,
      inputTokens: result.response?.inputTokens ?? 0,
      outputTokens: result.response?.outputTokens ?? 0,
      costMicro: result.response?.costMicro ?? 0n,
      estimatedCostMicro: result.costUnknown
        ? (this.estimateInputCostMicro?.(call.prompt) ?? null)
        : null,
      outcome: result.outcome,
    };
    emitRecord(this.sink, record);
  }

  /** One provider attempt under an idle deadline, the job deadline and the caller's signal. */
  private async runAttempt(call: GatewayCall): Promise<AttemptResult> {
    const { clock } = this;
    const { signal, budget } = call;
    const startMs = clock.now();
    // False when the caller hung up in the instant between being let through and sending.
    const sent = signal?.aborted !== true;
    const controller = new AbortController();

    let cut: Cut | null = null;
    let settled = false;
    const cutReason = (): Cut | null => cut;
    let rejectCut: (error: CutError) => void = () => undefined;
    const cutPromise = new Promise<never>((_, reject) => {
      rejectCut = reject;
    });
    cutPromise.catch(() => undefined);
    const trigger = (reason: Cut): void => {
      if (cut === null) {
        cut = reason;
        controller.abort();
        rejectCut(new CutError(reason));
      }
    };

    let idleTimer: TimerHandle | undefined;
    const armIdle = (): void => {
      if (cut !== null || settled) {
        return;
      }
      idleTimer?.cancel();
      idleTimer = clock.setTimeout(() => trigger('idle_timeout'), this.idleTimeoutMs);
    };
    const onAbort = (): void => trigger('aborted');
    signal?.addEventListener('abort', onAbort, { once: true });
    const deadlineTimer =
      budget.jobDeadlineMs === undefined
        ? undefined
        : clock.setTimeout(() => trigger('job_deadline'), budget.jobDeadlineMs - startMs);

    let ttfcMs: number | null = null;
    let answered = false;
    const finish = (exchange: Exchange): AttemptResult => ({
      ...exchange,
      ttfcMs,
      latencyMs: clock.now() - startMs,
      // A 429 or a 5xx is a refusal and costs nothing. A call we hang up on may have started. A
      // connection that failed before any answer may never have arrived, so it isn't guessed at.
      costUnknown: exchange.outcome !== 'ok' && sent && (answered || cut !== null),
    });

    armIdle();
    if (signal?.aborted === true) {
      trigger('aborted');
    }
    try {
      const work = this.exchange(call, controller.signal, startMs, armIdle, {
        answered: () => {
          answered = true;
        },
        content: (ms) => {
          ttfcMs ??= ms;
        },
      });
      work.catch(() => undefined);
      return finish(await Promise.race([work, cutPromise]));
    } catch (error) {
      const reason = cutReason();
      if (reason !== null) {
        return finish(failed(reason, `attempt ended: ${reason}`));
      }
      const message = error instanceof Error ? error.message : String(error);
      return finish(failed('server_error', `transport error: ${message}`));
    } finally {
      settled = true;
      idleTimer?.cancel();
      deadlineTimer?.cancel();
      signal?.removeEventListener('abort', onAbort);
      // Releases the connection whatever the outcome; a finished exchange is unaffected.
      controller.abort();
    }
  }

  private async exchange(
    call: GatewayCall,
    signal: AbortSignal,
    startMs: number,
    armIdle: () => void,
    progress: Progress,
  ): Promise<Exchange> {
    const response = await this.transport.send({
      jobId: call.jobId,
      attempt: call.attempt,
      callId: call.callId,
      prompt: call.prompt,
      stream: this.stream,
      signal,
    });
    const { status } = response;
    if (status === 429) {
      const retryAfterMs = parseRetryAfterMs(response.headers.get('retry-after'), this.clock.now());
      return failed('rate_limited', 'provider answered 429', retryAfterMs);
    }
    if (status >= 500) {
      return failed('server_error', `provider answered ${status}`);
    }
    if (status !== 200) {
      return failed('client_error', `provider answered ${status}`);
    }
    progress.answered();
    if (response.body === null) {
      return failed('server_error', 'provider sent no body');
    }

    const contentType = (response.headers.get('content-type') ?? '').toLowerCase();
    if (contentType.includes('text/event-stream')) {
      const parsed = await parseSseStream(response.body, {
        onContentDelta: (text) => {
          if (text.length > 0) {
            progress.content(this.clock.now() - startMs);
            armIdle();
          }
        },
      });
      return parsed.ok
        ? { outcome: 'ok', response: parsed.response, retryAfterMs: undefined, message: 'ok' }
        : failed(parsed.error.outcome, `${parsed.error.code}: ${parsed.error.message}`);
    }
    if (contentType.includes('application/json')) {
      const text = await readText(response.body);
      let reply: ModelResponse;
      try {
        reply = parseJsonReply(text);
      } catch (error) {
        const message = error instanceof Error ? error.message : String(error);
        return failed('server_error', `malformed JSON reply: ${message}`);
      }
      if (reply.text.length > 0) {
        progress.content(this.clock.now() - startMs);
      }
      return { outcome: 'ok', response: reply, retryAfterMs: undefined, message: 'ok' };
    }
    return failed('server_error', `unexpected content-type ${contentType}`);
  }
}
