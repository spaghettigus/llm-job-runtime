import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { Readable } from 'node:stream';
import { afterEach, describe, expect, it } from 'vitest';
import {
  CircuitBreaker,
  JsonlFileSink,
  MemorySink,
  ModelGateway,
  RetryBudget,
  StreamSink,
  VirtualClock,
  parseJsonReply,
  parseRetryAfterMs,
  parseSseStream,
  serializeRecord,
  stringifyJson,
} from '../src/index.js';
import type {
  Admission,
  GatewayCall,
  GatewayCallResult,
  RetryBudgetConfig,
  Transport,
  TransportRequest,
  TransportResponse,
} from '../src/index.js';

/** Everything here runs on a `VirtualClock`: no test waits for real time or needs a database. */

const T0 = Date.UTC(2030, 0, 1);
const enc = new TextEncoder();

// ---------------------------------------------------------------------------------------------
// Wire helpers

const frame = (eol: string, event: string, data: unknown): string =>
  `event: ${event}${eol}data: ${JSON.stringify(data)}${eol}${eol}`;
const delta = (text: string, eol = '\n'): string => frame(eol, 'content_delta', { text });
const usage = (cost: number | string = 2500, eol = '\n'): string =>
  frame(eol, 'usage', { inputTokens: 12, outputTokens: 7, costMicro: cost });
const done = (eol = '\n'): string => frame(eol, 'done', { finishReason: 'stop' });
const KEEP_ALIVE = ': keep-alive\n\n';
const PING = 'event: ping\ndata: {}\n\n';

const TEXT = 'héllo 世界 🎉';
const EXPECTED = {
  text: TEXT,
  inputTokens: 12,
  outputTokens: 7,
  costMicro: 3456n,
  finishReason: 'stop',
};

function wire(eol: string): string {
  return [
    `: hello${eol}${eol}`,
    delta('héllo ', eol),
    `event: ping${eol}${eol}`,
    delta('世界 ', eol),
    delta('', eol),
    delta('🎉', eol),
    usage(3456, eol),
    done(eol),
  ].join('');
}

async function* chunked(parts: Uint8Array[]): AsyncGenerator<Uint8Array> {
  for (const part of parts) {
    yield part;
  }
}

async function* once(text: string): AsyncGenerator<Uint8Array> {
  yield enc.encode(text);
}

// ---------------------------------------------------------------------------------------------
// A scripted transport on virtual time

type Step = [delayMs: number, data: string];
type Behavior = (request: TransportRequest) => TransportResponse | Promise<TransportResponse>;

async function* timedBody(
  clock: VirtualClock,
  signal: AbortSignal,
  steps: Step[],
): AsyncGenerator<Uint8Array> {
  for (const [delayMs, data] of steps) {
    await clock.sleep(delayMs, signal);
    yield enc.encode(data);
  }
}

async function* stallBody(
  clock: VirtualClock,
  signal: AbortSignal,
  lead: Step[],
  pingFrame: string,
  everyMs: number,
): AsyncGenerator<Uint8Array> {
  yield* timedBody(clock, signal, lead);
  for (;;) {
    await clock.sleep(everyMs, signal);
    yield enc.encode(pingFrame);
  }
}

const eventStream = (): Headers => new Headers({ 'content-type': 'text/event-stream' });

const stream =
  (clock: VirtualClock, steps: Step[]): Behavior =>
  (request) => ({
    status: 200,
    headers: eventStream(),
    body: timedBody(clock, request.signal, steps),
  });

const stall =
  (clock: VirtualClock, pingFrame: string, everyMs = 1000, lead: Step[] = []): Behavior =>
  (request) => ({
    status: 200,
    headers: eventStream(),
    body: stallBody(clock, request.signal, lead, pingFrame, everyMs),
  });

const okStream = (clock: VirtualClock, firstByteMs = 0): Behavior =>
  stream(clock, [
    [firstByteMs, delta('hi')],
    [0, usage()],
    [0, done()],
  ]);

const json =
  (body: string): Behavior =>
  () => ({
    status: 200,
    headers: new Headers({ 'content-type': 'application/json' }),
    body: once(body),
  });

const status =
  (code: number, headers: Record<string, string> = {}): Behavior =>
  () => ({ status: code, headers: new Headers(headers), body: once('') });

/** Never answers, until the attempt is aborted. */
const hang: Behavior = (request) =>
  new Promise<TransportResponse>((_, reject) => {
    request.signal.addEventListener('abort', () => reject(new Error('aborted')), { once: true });
  });

class FakeTransport implements Transport {
  readonly requests: TransportRequest[] = [];
  readonly startedAt: number[] = [];
  private readonly behaviors: Behavior[];

  constructor(
    private readonly clock: VirtualClock,
    behaviors: Behavior[],
    private readonly fallback: Behavior = status(500),
  ) {
    this.behaviors = [...behaviors];
  }

  send(request: TransportRequest): Promise<TransportResponse> {
    this.requests.push(request);
    this.startedAt.push(this.clock.now());
    return Promise.resolve((this.behaviors.shift() ?? this.fallback)(request));
  }
}

// ---------------------------------------------------------------------------------------------
// Fixtures

interface Rig {
  clock: VirtualClock;
  sink: MemorySink;
  breaker: CircuitBreaker;
  transport: FakeTransport;
  gateway: ModelGateway;
  budget: (config?: Partial<RetryBudgetConfig>) => RetryBudget;
}

function rig(
  behaviors: (clock: VirtualClock) => Behavior[] = () => [],
  options: {
    fallback?: Behavior;
    idleTimeoutMs?: number;
    stream?: boolean;
    estimateInputCostMicro?: ((prompt: string) => bigint) | undefined;
    throttleThreshold?: number;
    errorThreshold?: number;
  } = {},
): Rig {
  const clock = new VirtualClock(T0);
  const sink = new MemorySink();
  const breaker = new CircuitBreaker({
    clock,
    sink,
    throttleThreshold: options.throttleThreshold,
    errorThreshold: options.errorThreshold,
  });
  const transport = new FakeTransport(clock, behaviors(clock), options.fallback);
  const gateway = new ModelGateway({
    transport,
    clock,
    breaker,
    sink,
    idleTimeoutMs: options.idleTimeoutMs ?? 5000,
    stream: options.stream,
    estimateInputCostMicro: options.estimateInputCostMicro,
  });
  const budget = (config: Partial<RetryBudgetConfig> = {}): RetryBudget =>
    new RetryBudget({ maxAttempts: 4, baseBackoffMs: 100, maxBackoffMs: 2000, ...config }, clock);
  return { clock, sink, breaker, transport, gateway, budget };
}

const callOf = (budget: RetryBudget, extra: Partial<GatewayCall> = {}): GatewayCall => ({
  jobId: '42',
  attempt: 1,
  callId: 'job-42-a1-c1',
  prompt: 'hello',
  budget,
  ...extra,
});

/** Advances virtual time in small steps until `promise` settles. */
async function drive<T>(clock: VirtualClock, promise: Promise<T>, stepMs = 50): Promise<T> {
  let settled = false;
  promise.then(
    () => (settled = true),
    () => (settled = true),
  );
  await clock.flush();
  for (let elapsed = 0; !settled && elapsed < 600_000; elapsed += stepMs) {
    await clock.advanceBy(stepMs);
  }
  if (!settled) {
    throw new Error('promise did not settle on virtual time');
  }
  return promise;
}

/** Records when `promise` settles and with what, without waiting for it. */
function watch<T>(promise: Promise<T>): { settled: boolean; value: T | undefined } {
  const box: { settled: boolean; value: T | undefined } = { settled: false, value: undefined };
  void promise.then((value) => {
    box.settled = true;
    box.value = value;
  });
  return box;
}

function failure(result: GatewayCallResult): Extract<GatewayCallResult, { ok: false }> {
  if (result.ok) {
    throw new Error('expected the call to fail');
  }
  return result;
}

const attempts = (sink: MemorySink): Array<Record<string, unknown>> =>
  sink.records().filter((record) => record['type'] === 'call_attempt');

const transitions = (sink: MemorySink): string[] =>
  sink
    .records()
    .filter((record) => record['type'] === 'breaker_transition')
    .map(
      (record) => `${String(record['from'])}->${String(record['to'])}:${String(record['reason'])}`,
    );

// ---------------------------------------------------------------------------------------------

describe('VirtualClock', () => {
  it('runs timers in time order and lets continuations run between them', async () => {
    const clock = new VirtualClock(1000);
    const seen: string[] = [];
    const chain = (async () => {
      await clock.sleep(100);
      seen.push(`a@${clock.now()}`);
      await clock.sleep(100);
      seen.push(`b@${clock.now()}`);
      await clock.sleep(100);
      seen.push(`c@${clock.now()}`);
    })();
    clock.setTimeout(() => seen.push(`t@${clock.now()}`), 150);

    await clock.advanceBy(300);
    await chain;
    expect(seen).toEqual(['a@1100', 't@1150', 'b@1200', 'c@1300']);
    expect(clock.now()).toBe(1300);
    expect(clock.pendingTimers).toBe(0);
  });

  it('does not fire canceled timers and rejects an aborted sleep', async () => {
    const clock = new VirtualClock();
    let fired = false;
    clock.setTimeout(() => (fired = true), 10).cancel();
    const controller = new AbortController();
    const sleeping = clock.sleep(1000, controller.signal);
    const outcome = sleeping.then(
      () => 'woke',
      (error: Error) => error.name,
    );
    controller.abort();
    await clock.advanceBy(2000);
    expect(fired).toBe(false);
    expect(await outcome).toBe('AbortError');
    expect(clock.pendingTimers).toBe(0);
  });
});

describe('SSE parsing and reassembly', () => {
  for (const [name, eol] of [
    ['LF', '\n'],
    ['CRLF', '\r\n'],
    ['CR', '\r'],
  ] as const) {
    it(`reassembles the reply at every two-chunk split point (${name})`, async () => {
      const bytes = enc.encode(wire(eol));
      for (let at = 0; at <= bytes.length; at += 1) {
        const result = await parseSseStream(chunked([bytes.slice(0, at), bytes.slice(at)]));
        expect(result, `split at byte ${at}`).toEqual({ ok: true, response: EXPECTED });
      }
    });

    it(`reassembles the reply from one-byte chunks (${name})`, async () => {
      const bytes = enc.encode(wire(eol));
      const parts = Array.from(bytes, (byte) => Uint8Array.of(byte));
      expect(await parseSseStream(chunked(parts))).toEqual({ ok: true, response: EXPECTED });
    });
  }

  it('reads a ReadableStream as well as an async iterable', async () => {
    const web = Readable.toWeb(
      Readable.from([enc.encode(wire('\r\n'))]),
    ) as ReadableStream<Uint8Array>;
    expect(await parseSseStream(web)).toEqual({ ok: true, response: EXPECTED });
  });

  it('calls back for keep-alives, content, usage and done', async () => {
    const calls: string[] = [];
    const result = await parseSseStream(
      once(
        [
          ': comment\n\n',
          'event: ping\ndata: {}\n\n',
          'event: keepalive\n\n',
          delta(''),
          delta('a'),
          usage(7),
          done(),
          'event: content_delta\ndata: {"text":"ignored"}\n\n',
        ].join(''),
      ),
      {
        onKeepAlive: () => calls.push('keepalive'),
        onContentDelta: (text) => calls.push(`delta:${text}`),
        onUsage: (u) => calls.push(`usage:${u.costMicro}`),
        onDone: (d) => calls.push(`done:${d.finishReason}`),
        onError: () => calls.push('error'),
      },
    );
    expect(calls).toEqual([
      'keepalive',
      'keepalive',
      'keepalive',
      'delta:',
      'delta:a',
      'usage:7',
      'done:stop',
    ]);
    expect(result).toMatchObject({ ok: true, response: { text: 'a' } });
  });

  it('parses costMicro from a string exactly', async () => {
    const result = await parseSseStream(once(delta('x') + usage('9007199254740993') + done()));
    expect(result).toMatchObject({ ok: true, response: { costMicro: 9007199254740993n } });
  });

  it('reports EOF before event: done as a retryable stream_truncated error', async () => {
    const errors: unknown[] = [];
    const result = await parseSseStream(once(delta('partial') + usage()), {
      onError: (error) => errors.push(error),
    });
    expect(result).toMatchObject({
      ok: false,
      error: { outcome: 'stream_truncated', code: 'stream_truncated', retryable: true },
    });
    expect(errors).toEqual([
      { code: 'stream_truncated', message: expect.any(String), retryable: true },
    ]);
  });

  it('treats a frame cut off before its blank line as truncation', async () => {
    const result = await parseSseStream(once('event: done\ndata: {"finishReason":"stop"}\n'));
    expect(result).toMatchObject({ ok: false, error: { outcome: 'stream_truncated' } });
  });

  it('maps event: error to server_error when retryable and client_error when not', async () => {
    const retryable = await parseSseStream(
      once(frame('\n', 'error', { code: 'overloaded', message: 'busy', retryable: true })),
    );
    expect(retryable).toEqual({
      ok: false,
      error: { outcome: 'server_error', code: 'overloaded', message: 'busy', retryable: true },
    });
    const fatal = await parseSseStream(
      once(frame('\n', 'error', { code: 'bad_prompt', message: 'no', retryable: false })),
    );
    expect(fatal).toMatchObject({
      ok: false,
      error: { outcome: 'client_error', retryable: false },
    });
  });

  it('turns a malformed frame into a retryable protocol error', async () => {
    const result = await parseSseStream(once('event: content_delta\ndata: {nope\n\n'));
    expect(result).toMatchObject({
      ok: false,
      error: { outcome: 'server_error', code: 'protocol_error', retryable: true },
    });
  });

  it('gives a streamed and a non-streamed reply the same ModelResponse through the gateway', async () => {
    const body = JSON.stringify({
      text: TEXT,
      inputTokens: 12,
      outputTokens: 7,
      costMicro: 3456,
      finishReason: 'stop',
    });
    const bytes = enc.encode(wire('\r\n'));
    const oneByte = Array.from(bytes, (byte) => Uint8Array.of(byte));
    const viaStream = rig(() => [
      () => ({ status: 200, headers: eventStream(), body: chunked(oneByte) }),
    ]);
    const viaJson = rig(() => [json(body)], { stream: false });

    const streamed = await drive(
      viaStream.clock,
      viaStream.gateway.call(callOf(viaStream.budget())),
    );
    const plain = await drive(viaJson.clock, viaJson.gateway.call(callOf(viaJson.budget())));

    expect(streamed.ok && plain.ok).toBe(true);
    expect(streamed).toEqual({ ok: true, response: EXPECTED, attempts: 1 });
    expect(plain).toEqual(streamed);
    expect(viaStream.transport.requests[0]?.stream).toBe(true);
    expect(viaJson.transport.requests[0]?.stream).toBe(false);
  });

  it('keeps a JSON costMicro above 2^53 exact', () => {
    const reply = parseJsonReply(
      '{"text":"x","inputTokens":1,"outputTokens":1,"costMicro":9007199254740993,"finishReason":"length"}',
    );
    expect(reply.costMicro).toBe(9007199254740993n);
    expect(reply.finishReason).toBe('length');
  });
  it('keeps an SSE integer costMicro above 2^53 exact', async () => {
    const raw =
      'event: content_delta\ndata: {"text":"hi"}\n\n' +
      'event: usage\ndata: {"inputTokens":2,"outputTokens":3,"costMicro":9007199254740993}\n\n' +
      'event: done\ndata: {"finishReason":"stop"}\n\n';
    const parsed = await parseSseStream(once(raw));
    expect(parsed.ok).toBe(true);
    if (parsed.ok) {
      expect(parsed.response.costMicro).toBe(9007199254740993n);
    }
  });

  it('rejects event: done when no event: usage arrived', async () => {
    const raw =
      'event: content_delta\ndata: {"text":"free?"}\n\n' +
      'event: done\ndata: {"finishReason":"stop"}\n\n';
    const parsed = await parseSseStream(once(raw));
    expect(parsed).toMatchObject({
      ok: false,
      error: { outcome: 'server_error', code: 'protocol_error', retryable: true },
    });
  });
});

describe('idle deadline', () => {
  for (const [name, pingFrame] of [
    ['`: keep-alive` comments', KEEP_ALIVE],
    ['`event: ping` frames', PING],
    ['`event: keepalive` frames', 'event: keepalive\ndata: {}\n\n'],
  ] as const) {
    it(`fires at 5000ms although ${name} arrive every second`, async () => {
      const r = rig((clock) => [stall(clock, pingFrame)]);

      const result = failure(
        await drive(r.clock, r.gateway.call(callOf(r.budget({ maxAttempts: 1 })))),
      );

      expect(result.outcome).toBe('idle_timeout');
      const [record] = attempts(r.sink);
      expect(record).toMatchObject({ outcome: 'idle_timeout', latencyMs: 5000, ttfcMs: null });
      expect(r.transport.requests[0]?.signal.aborted).toBe(true);
    });
  }

  it('counts the wait for response headers', async () => {
    const r = rig(() => [hang]);
    const result = failure(
      await drive(r.clock, r.gateway.call(callOf(r.budget({ maxAttempts: 1 })))),
    );
    expect(result.outcome).toBe('idle_timeout');
    expect(attempts(r.sink)[0]).toMatchObject({ latencyMs: 5000 });
  });

  it('is reset by every non-empty content delta, so a long steady stream survives', async () => {
    const r = rig((clock) => [
      stream(clock, [
        [4000, delta('a')],
        [2000, KEEP_ALIVE],
        [2000, delta('b')],
        [4000, delta('c')],
        [1000, usage()],
        [0, done()],
      ]),
    ]);

    const result = await drive(r.clock, r.gateway.call(callOf(r.budget({ maxAttempts: 1 }))));

    expect(result).toMatchObject({ ok: true, response: { text: 'abc' } });
    expect(attempts(r.sink)[0]).toMatchObject({ latencyMs: 13_000, ttfcMs: 4000, outcome: 'ok' });
  });

  it('runs out 5000ms after the last content when only keep-alives follow it', async () => {
    const r = rig((clock) => [stall(clock, KEEP_ALIVE, 1000, [[3000, delta('partial')]])]);

    const result = failure(
      await drive(r.clock, r.gateway.call(callOf(r.budget({ maxAttempts: 1 })))),
    );

    expect(result.outcome).toBe('idle_timeout');
    expect(attempts(r.sink)[0]).toMatchObject({ latencyMs: 8000, ttfcMs: 3000 });
  });

  it('is not reset by an empty content delta', async () => {
    const r = rig((clock) => [stall(clock, KEEP_ALIVE, 1000, [[3000, delta('')]])]);

    const result = failure(
      await drive(r.clock, r.gateway.call(callOf(r.budget({ maxAttempts: 1 })))),
    );

    expect(result.outcome).toBe('idle_timeout');
    expect(attempts(r.sink)[0]).toMatchObject({ latencyMs: 5000, ttfcMs: null });
  });

  it('re-arms for every provider attempt', async () => {
    const r = rig((clock) => [hang, okStream(clock, 4000)]);

    const result = await drive(r.clock, r.gateway.call(callOf(r.budget())));

    expect(result.ok).toBe(true);
    expect(attempts(r.sink).map((a) => [a['outcome'], a['latencyMs']])).toEqual([
      ['idle_timeout', 5000],
      ['ok', 4000],
    ]);
  });
});

describe('time to first content', () => {
  it('is measured at the first non-empty delta, not at a leading keep-alive or empty delta', async () => {
    const r = rig((clock) => [
      stream(clock, [
        [0, KEEP_ALIVE],
        [1000, PING],
        [500, delta('')],
        [1000, delta('Hi')],
        [500, usage()],
        [0, done()],
      ]),
    ]);

    const result = await drive(r.clock, r.gateway.call(callOf(r.budget())));

    expect(result.ok).toBe(true);
    expect(attempts(r.sink)[0]).toMatchObject({ ttfcMs: 2500, latencyMs: 3000 });
  });
});

describe('retry budget', () => {
  it('caps total attempts across calls and nested retry layers, with exponential backoff', async () => {
    const r = rig(undefined, { errorThreshold: 100 });
    const budget = r.budget({ maxAttempts: 3 });

    const first = failure(await drive(r.clock, r.gateway.call(callOf(budget))));
    expect(first).toMatchObject({ outcome: 'server_error', attempts: 3, budgetExhausted: true });
    expect(r.transport.startedAt.map((at) => at - T0)).toEqual([0, 100, 300]);

    // An outer layer that keeps retrying the call cannot get past the same budget.
    for (let outer = 0; outer < 5; outer += 1) {
      const again = failure(await drive(r.clock, r.gateway.call(callOf(budget))));
      expect(again.budgetExhausted).toBe(true);
      expect(again.attempts).toBe(0);
    }
    expect(r.transport.requests).toHaveLength(3);
    expect(budget.attemptsUsed).toBe(3);
    expect(attempts(r.sink)).toHaveLength(3);
  });

  it('is shared by calls that run at the same time', async () => {
    const r = rig(undefined, { errorThreshold: 100 });
    const budget = r.budget({ maxAttempts: 3, baseBackoffMs: 10 });

    const results = await drive(
      r.clock,
      Promise.all([r.gateway.call(callOf(budget)), r.gateway.call(callOf(budget))]),
    );

    expect(r.transport.requests).toHaveLength(3);
    expect(results.every((result) => !result.ok)).toBe(true);
    expect(results.map((result) => result.ok === false && result.attempts).sort()).toEqual([1, 2]);
  });

  it('applies the injected jitter and the backoff cap', async () => {
    const r = rig(undefined, { errorThreshold: 100 });
    const budget = r.budget({
      maxAttempts: 5,
      baseBackoffMs: 100,
      maxBackoffMs: 250,
      jitter: (delayMs) => delayMs / 2,
    });

    await drive(r.clock, r.gateway.call(callOf(budget)));

    // Backoff 100, 200, 250 (capped), 250, halved by the jitter.
    expect(r.transport.startedAt.map((at) => at - T0)).toEqual([0, 50, 150, 275, 400]);
  });

  it('resets the backoff after a success', async () => {
    const r = rig((clock) => [status(500), okStream(clock), status(500), okStream(clock)], {
      errorThreshold: 100,
    });
    const budget = r.budget({ maxAttempts: 10 });

    await drive(r.clock, r.gateway.call(callOf(budget)));
    await drive(r.clock, r.gateway.call(callOf(budget)));

    // Each failure was the first since a success, so each waited the base 100ms.
    const starts = r.transport.startedAt.map((at) => at - T0);
    expect(starts[1]! - starts[0]!).toBe(100);
    expect(starts[3]! - starts[2]!).toBe(100);
  });

  it('waits for Retry-After when it fits before the job deadline', async () => {
    const r = rig((clock) => [status(429, { 'retry-after': '2' }), okStream(clock)]);

    const result = await drive(
      r.clock,
      r.gateway.call(callOf(r.budget({ jobDeadlineMs: T0 + 10_000 }))),
    );

    expect(result.ok).toBe(true);
    expect(r.transport.startedAt.map((at) => at - T0)).toEqual([0, 2000]);
  });

  for (const [name, deadlineOffset] of [
    ['after', 1500],
    ['exactly at', 2000],
  ] as const) {
    it(`ends the call at once with job_deadline when Retry-After ends ${name} the deadline`, async () => {
      const r = rig((clock) => [status(429, { 'retry-after': '2' }), okStream(clock)]);

      const pending = watch(
        r.gateway.call(callOf(r.budget({ jobDeadlineMs: T0 + deadlineOffset }))),
      );
      await r.clock.flush(); // no virtual time passes

      expect(pending.settled).toBe(true);
      expect(r.clock.now()).toBe(T0);
      expect(r.clock.pendingTimers).toBe(0);
      expect(failure(pending.value as GatewayCallResult)).toMatchObject({
        outcome: 'job_deadline',
        attempts: 1,
      });
      expect(r.transport.requests).toHaveLength(1);
      expect(r.breaker.consecutiveThrottles).toBe(1);
    });
  }

  it('cuts an attempt that is still running when the job deadline arrives', async () => {
    const r = rig((clock) => [stall(clock, KEEP_ALIVE)]);

    const result = failure(
      await drive(r.clock, r.gateway.call(callOf(r.budget({ jobDeadlineMs: T0 + 3500 })))),
    );

    expect(result.outcome).toBe('job_deadline');
    expect(attempts(r.sink)[0]).toMatchObject({ outcome: 'job_deadline', latencyMs: 3500 });
    expect(r.breaker.state).toBe('closed');
    expect(r.breaker.consecutiveServerFailures).toBe(0);
  });

  it('stops waiting to retry when the caller aborts', async () => {
    const r = rig(() => [status(500)]);
    const controller = new AbortController();

    const pending = r.gateway.call(callOf(r.budget(), { signal: controller.signal }));
    await r.clock.advanceBy(50);
    controller.abort();
    const result = failure(await drive(r.clock, pending));

    expect(result.outcome).toBe('aborted');
    expect(r.transport.requests).toHaveLength(1);
    expect(r.clock.pendingTimers).toBe(0);
  });

  it('parses Retry-After as seconds or as an HTTP date', () => {
    const now = Date.parse('Wed, 21 Oct 2015 07:27:30 GMT');
    expect(parseRetryAfterMs('5', now)).toBe(5000);
    expect(parseRetryAfterMs(' 0 ', now)).toBe(0);
    expect(parseRetryAfterMs('Wed, 21 Oct 2015 07:28:00 GMT', now)).toBe(30_000);
    expect(parseRetryAfterMs('Wed, 21 Oct 2015 07:20:00 GMT', now)).toBe(0);
    expect(parseRetryAfterMs('-5', now)).toBeUndefined();
    expect(parseRetryAfterMs('soon', now)).toBeUndefined();
    expect(parseRetryAfterMs('', now)).toBeUndefined();
    expect(parseRetryAfterMs(null, now)).toBeUndefined();
    expect(parseRetryAfterMs(undefined, now)).toBeUndefined();
  });
});

// ---------------------------------------------------------------------------------------------

describe('circuit breaker', () => {
  function breakerRig() {
    const clock = new VirtualClock(T0);
    const sink = new MemorySink();
    const breaker = new CircuitBreaker({ clock, sink });
    const report = async (outcome: 'rate_limited' | 'server_failure' | 'ok' | 'neutral', n = 1) => {
      for (let i = 0; i < n; i += 1) {
        const admission = await breaker.acquire();
        if (admission.kind !== 'admitted') {
          throw new Error(`expected admission, got ${admission.kind}`);
        }
        admission.ticket.release(outcome);
      }
    };
    return { clock, sink, breaker, report };
  }

  const admitted = (box: { value: Admission | undefined }) =>
    box.value?.kind === 'admitted' ? box.value.ticket : undefined;

  describe('pacing mode', () => {
    it('goes closed -> open_pacing -> half_open -> closed; waiters queue behind a single probe', async () => {
      const { clock, sink, breaker, report } = breakerRig();
      await report('rate_limited', 2);
      expect(breaker.state).toBe('closed');
      await report('rate_limited');
      expect(breaker.state).toBe('open_pacing');
      expect(breaker.openUntilMs).toBe(T0 + 500);

      const a = watch(breaker.acquire());
      const b = watch(breaker.acquire());
      const c = watch(breaker.acquire());
      await clock.advanceBy(499);
      expect([a.settled, b.settled, c.settled]).toEqual([false, false, false]);

      await clock.advanceBy(1);
      expect(breaker.state).toBe('half_open');
      expect(a.settled).toBe(true);
      expect(a.value).toMatchObject({ kind: 'admitted', ticket: { probe: true } });
      expect([b.settled, c.settled]).toEqual([false, false]);

      admitted(a)?.release('ok');
      await clock.flush();
      expect(breaker.state).toBe('closed');
      expect(b.value).toMatchObject({ kind: 'admitted', ticket: { probe: false } });
      expect(c.value).toMatchObject({ kind: 'admitted', ticket: { probe: false } });
      expect(transitions(sink)).toEqual([
        'closed->open_pacing:rate_limited',
        'open_pacing->half_open:cooldown_elapsed',
        'half_open->closed:ok',
      ]);
    });

    it('goes half_open -> open_pacing on a 429 probe; waiters wait again and the next one probes', async () => {
      const { clock, sink, breaker, report } = breakerRig();
      await report('rate_limited', 3);
      const a = watch(breaker.acquire());
      const b = watch(breaker.acquire());
      const c = watch(breaker.acquire());
      await clock.advanceBy(500);
      expect(a.settled).toBe(true);

      admitted(a)?.release('rate_limited');
      await clock.flush();
      expect(breaker.state).toBe('open_pacing');
      expect(breaker.openUntilMs).toBe(T0 + 1000);
      expect([b.settled, c.settled]).toEqual([false, false]);

      await clock.advanceBy(499);
      expect([b.settled, c.settled]).toEqual([false, false]);
      await clock.advanceBy(1);
      expect(b.value).toMatchObject({ kind: 'admitted', ticket: { probe: true } });
      expect(c.settled).toBe(false);

      admitted(b)?.release('ok');
      await clock.flush();
      expect(c.value).toMatchObject({ kind: 'admitted', ticket: { probe: false } });
      expect(transitions(sink)).toEqual([
        'closed->open_pacing:rate_limited',
        'open_pacing->half_open:cooldown_elapsed',
        'half_open->open_pacing:rate_limited',
        'open_pacing->half_open:cooldown_elapsed',
        'half_open->closed:ok',
      ]);
    });

    it('fails a waiter with job_deadline when the cooldown would reach its deadline', async () => {
      const { clock, breaker, report } = breakerRig();
      await report('rate_limited', 3);

      const pending = watch(breaker.acquire({ jobDeadlineMs: T0 + 500 }));
      await clock.flush(); // no time passes
      expect(pending.value).toEqual({ kind: 'job_deadline' });

      const later = watch(breaker.acquire({ jobDeadlineMs: T0 + 501 }));
      await clock.advanceBy(500);
      expect(later.value).toMatchObject({ kind: 'admitted', ticket: { probe: true } });
    });

    it('fails a waiter behind the probe at its own deadline, and on abort', async () => {
      const { clock, breaker, report } = breakerRig();
      await report('rate_limited', 3);
      const probe = watch(breaker.acquire());
      const bounded = watch(breaker.acquire({ jobDeadlineMs: T0 + 700 }));
      const controller = new AbortController();
      const abortable = watch(breaker.acquire({ signal: controller.signal }));
      const patient = watch(breaker.acquire());

      await clock.advanceBy(500);
      expect(probe.settled).toBe(true);
      expect([bounded.settled, abortable.settled]).toEqual([false, false]);

      await clock.advanceBy(200);
      expect(bounded.value).toEqual({ kind: 'job_deadline' });
      controller.abort();
      await clock.flush();
      expect(abortable.value).toEqual({ kind: 'aborted' });
      expect(patient.settled).toBe(false);
      expect(clock.pendingTimers).toBe(0);
    });
  });

  describe('refusing mode', () => {
    it('goes closed -> open_refusing -> half_open -> closed, refusing at once and admitting one probe', async () => {
      const { clock, sink, breaker, report } = breakerRig();
      await report('server_failure', 3);
      expect(breaker.state).toBe('open_refusing');
      expect(breaker.openUntilMs).toBe(T0 + 1000);

      const refused = watch(breaker.acquire());
      await clock.flush(); // no time passes
      expect(refused.value).toEqual({ kind: 'refused' });

      await clock.advanceBy(999);
      expect(await breaker.acquire()).toEqual({ kind: 'refused' });
      await clock.advanceBy(1);
      const probe = await breaker.acquire();
      expect(probe).toMatchObject({ kind: 'admitted', ticket: { probe: true } });
      expect(breaker.state).toBe('half_open');
      expect(await breaker.acquire()).toEqual({ kind: 'refused' });

      if (probe.kind === 'admitted') {
        probe.ticket.release('ok');
      }
      expect(breaker.state).toBe('closed');
      expect(await breaker.acquire()).toMatchObject({ kind: 'admitted', ticket: { probe: false } });
      expect(transitions(sink)).toEqual([
        'closed->open_refusing:server_failure',
        'open_refusing->half_open:cooldown_elapsed',
        'half_open->closed:ok',
      ]);
    });

    it('goes half_open -> open_refusing when the probe fails', async () => {
      const { clock, breaker, report } = breakerRig();
      await report('server_failure', 3);
      await clock.advanceBy(1000);
      const probe = await breaker.acquire();
      if (probe.kind === 'admitted') {
        probe.ticket.release('server_failure');
      }
      expect(breaker.state).toBe('open_refusing');
      expect(breaker.openUntilMs).toBe(T0 + 2000);
    });
  });

  describe('counters', () => {
    it('counts consecutive outcomes of one kind; the other kind and ok reset them', async () => {
      const { breaker, report } = breakerRig();
      await report('rate_limited', 2);
      await report('server_failure');
      await report('rate_limited', 2);
      expect(breaker.state).toBe('closed');
      await report('ok');
      await report('server_failure', 2);
      await report('ok');
      await report('server_failure', 2);
      expect(breaker.state).toBe('closed');
      expect(breaker.consecutiveServerFailures).toBe(2);
    });

    it('ignores an outcome from an attempt admitted before the breaker opened', async () => {
      const { breaker, report } = breakerRig();
      const straggler = await breaker.acquire();
      await report('server_failure', 3);
      expect(breaker.state).toBe('open_refusing');
      if (straggler.kind === 'admitted') {
        straggler.ticket.release('ok');
        straggler.ticket.release('server_failure'); // a second release changes nothing
      }
      expect(breaker.state).toBe('open_refusing');
    });
  });

  describe('neutral outcomes', () => {
    it('change no counter and no state while closed', async () => {
      const { breaker, report } = breakerRig();
      await report('rate_limited', 2);
      await report('neutral', 10);
      expect(breaker.state).toBe('closed');
      expect(breaker.consecutiveThrottles).toBe(2);
      await report('rate_limited');
      expect(breaker.state).toBe('open_pacing');
    });

    it('free the probe slot of a pacing breaker so the next waiter probes at once', async () => {
      const { clock, sink, breaker, report } = breakerRig();
      await report('rate_limited', 3);
      const a = watch(breaker.acquire());
      const b = watch(breaker.acquire());
      const c = watch(breaker.acquire());
      await clock.advanceBy(500);
      expect(a.settled).toBe(true);

      admitted(a)?.release('neutral');
      await clock.flush();

      expect(clock.now()).toBe(T0 + 500);
      expect(b.value).toMatchObject({ kind: 'admitted', ticket: { probe: true } });
      expect(c.settled).toBe(false);
      expect(breaker.state).toBe('half_open');
      admitted(b)?.release('ok');
      await clock.flush();
      expect(c.value).toMatchObject({ kind: 'admitted', ticket: { probe: false } });
      expect(transitions(sink)).toEqual([
        'closed->open_pacing:rate_limited',
        'open_pacing->half_open:cooldown_elapsed',
        'half_open->open_pacing:neutral',
        'open_pacing->half_open:cooldown_elapsed',
        'half_open->closed:ok',
      ]);
    });

    it('return a refusing breaker to open_refusing with openUntil = now, never wedging half_open', async () => {
      const { clock, breaker, report } = breakerRig();
      await report('server_failure', 3);
      await clock.advanceBy(1200);
      const first = await breaker.acquire();
      expect(breaker.state).toBe('half_open');
      if (first.kind === 'admitted') {
        first.ticket.release('neutral');
      }
      expect(breaker.state).toBe('open_refusing');
      expect(breaker.openUntilMs).toBe(clock.now());

      const second = await breaker.acquire();
      expect(second).toMatchObject({ kind: 'admitted', ticket: { probe: true } });
      if (second.kind === 'admitted') {
        second.ticket.release('ok');
      }
      expect(breaker.state).toBe('closed');
    });
  });
});

describe('circuit breaker through the gateway', () => {
  it('paces: three 429s open it, the call waits out the cooldown and probes, and it closes', async () => {
    const r = rig((clock) => [status(429), status(429), status(429), okStream(clock)]);
    const { transport, gateway } = r;

    const result = await drive(r.clock, gateway.call(callOf(r.budget({ maxAttempts: 4 }))));

    expect(result.ok).toBe(true);
    // 429s at 0, 100 and 300 (backoffs 100, 200). The third opens the breaker until 800.
    expect(transport.startedAt.map((at) => at - T0)).toEqual([0, 100, 300, 800]);
    expect(transitions(r.sink)).toEqual([
      'closed->open_pacing:rate_limited',
      'open_pacing->half_open:cooldown_elapsed',
      'half_open->closed:ok',
    ]);
    expect(attempts(r.sink).map((a) => a['outcome'])).toEqual([
      'rate_limited',
      'rate_limited',
      'rate_limited',
      'ok',
    ]);
  });

  it('refuses: three 5xx open it, then calls fail at once without spending budget; one probe heals it', async () => {
    const r = rig((clock) => [status(500), status(500), status(500), okStream(clock, 100)]);
    const { transport, gateway } = r;

    // 500s at 0, 100 and 300 open the breaker until 1300; the retry at 700 is refused.
    const first = failure(
      await drive(r.clock, gateway.call(callOf(r.budget({ maxAttempts: 10 })))),
    );
    expect(first).toMatchObject({
      outcome: 'breaker_refused',
      attempts: 3,
      budgetExhausted: false,
    });
    expect(r.breaker.state).toBe('open_refusing');
    expect(transport.requests).toHaveLength(3);
    const refusedRecord = attempts(r.sink)[3];
    expect(refusedRecord).toMatchObject({
      outcome: 'breaker_refused',
      latencyMs: 0,
      ttfcMs: null,
      inputTokens: 0,
      outputTokens: 0,
      costMicro: 0,
      callId: 'job-42-a1-c1',
    });

    // Another job: refused immediately, its budget untouched.
    const other = r.budget({ maxAttempts: 2 });
    const refused = watch(gateway.call(callOf(other, { jobId: '43', callId: 'job-43-a1-c1' })));
    await r.clock.flush();
    expect(failure(refused.value as GatewayCallResult)).toMatchObject({
      outcome: 'breaker_refused',
      attempts: 0,
    });
    expect(other.attemptsUsed).toBe(0);
    expect(transport.requests).toHaveLength(3);

    // After the cooldown one call probes; a concurrent call is refused meanwhile.
    await r.clock.advanceTo(T0 + 1300);
    const probe = gateway.call(callOf(r.budget(), { jobId: '44', callId: 'job-44-a1-c1' }));
    await r.clock.flush();
    expect(r.breaker.state).toBe('half_open');
    const concurrentBudget = r.budget();
    const concurrent = watch(
      gateway.call(callOf(concurrentBudget, { jobId: '45', callId: 'job-45-a1-c1' })),
    );
    await r.clock.flush();
    expect(failure(concurrent.value as GatewayCallResult).outcome).toBe('breaker_refused');
    expect(concurrentBudget.attemptsUsed).toBe(0);

    expect((await drive(r.clock, probe)).ok).toBe(true);
    expect(r.breaker.state).toBe('closed');
    expect(transport.requests).toHaveLength(4);
    expect(transitions(r.sink)).toEqual([
      'closed->open_refusing:server_failure',
      'open_refusing->half_open:cooldown_elapsed',
      'half_open->closed:ok',
    ]);
  });

  it('does not open on client errors, deadline cuts or aborts', async () => {
    const r = rig(
      (clock) => [
        ...Array.from({ length: 5 }, () => status(400)),
        ...Array.from({ length: 3 }, () => stall(clock, KEEP_ALIVE)),
        stall(clock, KEEP_ALIVE),
      ],
      { throttleThreshold: 1, errorThreshold: 1 },
    );

    for (let i = 0; i < 5; i += 1) {
      const result = failure(await drive(r.clock, r.gateway.call(callOf(r.budget()))));
      expect(result).toMatchObject({ outcome: 'client_error', attempts: 1 });
    }
    for (let i = 0; i < 3; i += 1) {
      const cut = failure(
        await drive(
          r.clock,
          r.gateway.call(callOf(r.budget({ jobDeadlineMs: r.clock.now() + 1000 }))),
        ),
      );
      expect(cut.outcome).toBe('job_deadline');
    }
    const controller = new AbortController();
    const aborted = r.gateway.call(callOf(r.budget(), { signal: controller.signal }));
    await r.clock.advanceBy(200);
    controller.abort();
    expect(failure(await drive(r.clock, aborted)).outcome).toBe('aborted');

    // With a threshold of one, any counted failure would have opened it.
    expect(r.transport.requests).toHaveLength(9);
    expect(r.breaker.state).toBe('closed');
    expect(r.breaker.consecutiveThrottles).toBe(0);
    expect(r.breaker.consecutiveServerFailures).toBe(0);
    expect(transitions(r.sink)).toEqual([]);
  });

  it('does not wedge half_open when the probe call is cut by its job deadline', async () => {
    const r = rig((clock) => [
      status(500),
      status(500),
      status(500),
      stall(clock, KEEP_ALIVE),
      okStream(clock),
    ]);
    const { gateway } = r;
    await drive(r.clock, gateway.call(callOf(r.budget({ maxAttempts: 3 }))));
    expect(r.breaker.state).toBe('open_refusing');
    await r.clock.advanceTo(r.breaker.openUntilMs);

    const probe = failure(
      await drive(
        r.clock,
        gateway.call(callOf(r.budget({ jobDeadlineMs: r.clock.now() + 200 }), { jobId: '50' })),
      ),
    );

    expect(probe.outcome).toBe('job_deadline');
    expect(r.breaker.state).toBe('open_refusing');
    expect(r.breaker.openUntilMs).toBe(r.clock.now());
    const next = await drive(r.clock, gateway.call(callOf(r.budget(), { jobId: '51' })));
    expect(next.ok).toBe(true);
    expect(r.breaker.state).toBe('closed');
  });
});

// ---------------------------------------------------------------------------------------------

describe('the cost of a call the provider never priced', () => {
  const estimateInputCostMicro = (prompt: string): bigint => BigInt(prompt.length) * 10n;
  const cost = async (
    behavior: (clock: VirtualClock) => Behavior,
    options: { estimate?: boolean; call?: Partial<GatewayCall>; deadlineMs?: number } = {},
  ): Promise<unknown[]> => {
    const r = rig((clock) => [behavior(clock)], {
      idleTimeoutMs: 1000,
      estimateInputCostMicro: options.estimate === false ? undefined : estimateInputCostMicro,
    });
    const budget = r.budget({
      maxAttempts: 1,
      jobDeadlineMs: options.deadlineMs === undefined ? undefined : T0 + options.deadlineMs,
    });
    await drive(r.clock, r.gateway.call(callOf(budget, options.call)));
    return attempts(r.sink).map((a) => [a['outcome'], a['costMicro'], a['estimatedCostMicro']]);
  };

  it('is a guess at the input when the call was sent and then cut off', async () => {
    // "hello" is five characters, at 10 each.
    expect(await cost(() => hang)).toEqual([['idle_timeout', 0, 50]]);
    expect(await cost((clock) => stall(clock, ': ping\n\n', 100, [[0, delta('hi')]]))).toEqual([
      ['idle_timeout', 0, 50],
    ]);
    expect(await cost((clock) => stream(clock, [[0, delta('hi')]]))).toEqual([
      ['stream_truncated', 0, 50],
    ]);
    expect(await cost(() => hang, { deadlineMs: 500 })).toEqual([['job_deadline', 0, 50]]);
    // Finished, but never said what it cost.
    expect(await cost((clock) => stream(clock, [[0, done()]]))).toEqual([['server_error', 0, 50]]);
  });

  it('is a guess when the caller hangs up after the call was sent', async () => {
    const controller = new AbortController();
    const behavior = (clock: VirtualClock): Behavior => {
      clock.setTimeout(() => controller.abort(), 200);
      return hang;
    };
    expect(await cost(behavior, { call: { signal: controller.signal } })).toEqual([
      ['aborted', 0, 50],
    ]);
  });

  it('is null when the provider gave a cost or refused the call', async () => {
    expect(await cost((clock) => okStream(clock))).toEqual([['ok', 2500, null]]);
    expect(await cost(() => status(429))).toEqual([['rate_limited', 0, null]]);
    expect(await cost(() => status(503))).toEqual([['server_error', 0, null]]);
    expect(await cost(() => status(400))).toEqual([['client_error', 0, null]]);
  });

  it('is null when the connection failed before the provider answered', async () => {
    const refused = (): Behavior => () => Promise.reject(new Error('ECONNREFUSED'));
    expect(await cost(refused)).toEqual([['server_error', 0, null]]);
  });

  it('is null when the caller hung up before the call was sent', async () => {
    // Hangs up after each number of microtasks, so that one lands between the breaker and the send.
    const seen = new Set<boolean>();
    for (let ticks = 0; ticks < 12; ticks += 1) {
      const controller = new AbortController();
      let sent = false;
      const behavior = (): Behavior => (request) => {
        sent = !request.signal.aborted;
        return hang(request);
      };
      const result = cost(behavior, { call: { signal: controller.signal } });
      for (let i = 0; i < ticks; i += 1) {
        await Promise.resolve();
      }
      controller.abort();
      for (const record of await result) {
        expect(record).toEqual(['aborted', 0, sent ? 50 : null]);
        seen.add(sent);
      }
    }
    expect(seen).toEqual(new Set([true, false]));
  });

  it('is null when the gateway has no estimator', async () => {
    expect(await cost(() => hang, { estimate: false })).toEqual([['idle_timeout', 0, null]]);
  });
});

// ---------------------------------------------------------------------------------------------

describe('JSONL telemetry', () => {
  it('writes one JSON line per attempt and per transition, with exact integer costs', async () => {
    const r = rig((clock) => [
      status(429),
      status(429),
      status(429),
      stream(clock, [
        [100, delta('hi')],
        [0, usage('9007199254740993')],
        [0, done()],
      ]),
    ]);

    await drive(r.clock, r.gateway.call(callOf(r.budget())));

    expect(r.sink.lines.length).toBe(7);
    for (const line of r.sink.lines) {
      expect(line).not.toContain('\n');
      expect(() => JSON.parse(line)).not.toThrow();
    }
    const records = r.sink.records();
    expect(records.map((record) => record['type'])).toEqual([
      'call_attempt',
      'call_attempt',
      'call_attempt',
      'breaker_transition',
      'breaker_transition',
      'call_attempt',
      'breaker_transition',
    ]);

    const callAttempts = records.filter((record) => record['type'] === 'call_attempt');
    for (const record of callAttempts) {
      expect(Object.keys(record).sort()).toEqual(
        [
          'attempt',
          'callId',
          'costMicro',
          'estimatedCostMicro',
          'inputTokens',
          'jobId',
          'latencyMs',
          'outcome',
          'outputTokens',
          'ttfcMs',
          'tsMs',
          'type',
        ].sort(),
      );
      expect(typeof record['costMicro']).toBe('number');
      expect(record).not.toHaveProperty('breaker');
      expect(record).not.toHaveProperty('state');
    }
    expect(callAttempts[0]).toMatchObject({
      jobId: '42',
      callId: 'job-42-a1-c1',
      attempt: 1,
      outcome: 'rate_limited',
      ttfcMs: null,
      costMicro: 0,
    });
    expect(callAttempts[3]).toMatchObject({
      outcome: 'ok',
      ttfcMs: 100,
      latencyMs: 100,
      inputTokens: 12,
      outputTokens: 7,
    });
    // The cost is a bare integer in the text, not a string and not rounded to a double.
    const okLine = r.sink.lines.find((line) => line.includes('"outcome":"ok"')) ?? '';
    expect(okLine).toContain('"costMicro":9007199254740993,');
    expect(okLine).not.toContain('"costMicro":"');

    const moves = records.filter((record) => record['type'] === 'breaker_transition');
    expect(moves[0]).toEqual({
      type: 'breaker_transition',
      tsMs: T0 + 300,
      from: 'closed',
      to: 'open_pacing',
      reason: 'rate_limited',
    });
  });

  it('serializes bigint as an exact integer and leaves other values to JSON', () => {
    const big = 2n ** 70n + 1n;
    const text = stringifyJson({
      a: big,
      b: [1, null, undefined, 'x"y'],
      c: { d: true },
      e: undefined,
    });
    expect(text).toBe(`{"a":${big},"b":[1,null,null,"x\\"y"],"c":{"d":true}}`);
    expect(() => stringifyJson({ n: Number.NaN })).toThrow();
    expect(
      serializeRecord({
        type: 'call_attempt',
        tsMs: 1,
        jobId: '1',
        callId: 'c',
        attempt: 1,
        latencyMs: 2,
        ttfcMs: null,
        inputTokens: 0,
        outputTokens: 0,
        costMicro: 0n,
        estimatedCostMicro: null,
        outcome: 'ok',
      }),
    ).toContain('"ttfcMs":null,"inputTokens":0,"outputTokens":0,"costMicro":0,');
  });

  describe('sinks', () => {
    const dirs: string[] = [];
    afterEach(() => {
      for (const dir of dirs.splice(0)) {
        rmSync(dir, { recursive: true, force: true });
      }
    });

    it('JsonlFileSink appends one line per record, and appends to an existing file', () => {
      const dir = mkdtempSync(path.join(tmpdir(), 'jsonl-sink-'));
      dirs.push(dir);
      const file = path.join(dir, 'nested', 'out.jsonl');
      const first = new JsonlFileSink(file);
      first.write('{"n":1}');
      first.write('{"n":2}');
      first.close();
      const second = new JsonlFileSink(file);
      second.write('{"n":3}');
      second.close();
      expect(readFileSync(file, 'utf8')).toBe('{"n":1}\n{"n":2}\n{"n":3}\n');
      expect(() => second.write('{}')).toThrow();
    });

    it('StreamSink writes each line followed by a newline', () => {
      const chunks: string[] = [];
      new StreamSink({ write: (chunk: string) => chunks.push(chunk) }).write('{"n":1}');
      expect(chunks).toEqual(['{"n":1}\n']);
    });
  });
});
