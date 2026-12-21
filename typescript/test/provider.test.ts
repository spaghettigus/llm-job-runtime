import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import {
  CircuitBreaker,
  FetchTransport,
  MemorySink,
  ModelGateway,
  RealClock,
  RetryBudget,
  ScriptedProvider,
} from '../src/index.js';
import type { GatewayCallResult } from '../src/index.js';

/** The scripted provider over real HTTP, through the real fetch transport. Needs no database. */

let provider: ScriptedProvider;
let sink: MemorySink;

beforeEach(async () => {
  provider = await ScriptedProvider.start();
  sink = new MemorySink();
});

afterEach(async () => {
  await provider.close();
});

function call(
  options: {
    idleTimeoutMs?: number;
    stream?: boolean;
    maxAttempts?: number;
    signal?: AbortSignal;
  } = {},
): Promise<GatewayCallResult> {
  const clock = new RealClock();
  const gateway = new ModelGateway({
    transport: new FetchTransport(provider.url),
    clock,
    breaker: new CircuitBreaker({ clock, sink }),
    sink,
    idleTimeoutMs: options.idleTimeoutMs,
    stream: options.stream,
  });
  return gateway.call({
    jobId: '7',
    attempt: 2,
    callId: 'job-7-a2-c1',
    prompt: 'say hi',
    budget: new RetryBudget(
      { maxAttempts: options.maxAttempts ?? 1, baseBackoffMs: 1, maxBackoffMs: 1 },
      clock,
    ),
    signal: options.signal,
  });
}

describe('ScriptedProvider', () => {
  it('binds 127.0.0.1 on a free port and records what it was sent', async () => {
    expect(provider.url).toMatch(/^http:\/\/127\.0\.0\.1:\d+$/);

    const result = await call();

    expect(result).toEqual({
      ok: true,
      attempts: 1,
      response: {
        text: 'Hello, world',
        inputTokens: 10,
        outputTokens: 5,
        costMicro: 2500n,
        finishReason: 'stop',
      },
    });
    expect(provider.requestCount).toBe(1);
    expect(provider.requests[0]).toMatchObject({
      method: 'POST',
      path: '/v1/generate',
      accept: 'text/event-stream',
      body: { jobId: '7', attempt: 2, callId: 'job-7-a2-c1', prompt: 'say hi' },
    });
    expect(provider.requests[0]?.headers['content-type']).toBe('application/json');
  });

  it('answers a non-streaming request with JSON, exact above 2^53', async () => {
    provider.enqueue({ kind: 'json', text: 'plain', costMicro: 9007199254740993n });

    const result = await call({ stream: false });

    expect(result).toMatchObject({
      ok: true,
      response: { text: 'plain', costMicro: 9007199254740993n },
    });
    expect(provider.requests[0]?.accept).toBe('application/json');
  });

  it('streams CRLF frames, leading keep-alives and a string cost', async () => {
    provider.enqueue({
      kind: 'stream',
      chunks: ['héllo ', '世界'],
      lineEnding: '\r\n',
      leadingKeepAlives: 2,
      costAsString: true,
      costMicro: 9007199254740993n,
      finishReason: 'length',
    });

    const result = await call();

    expect(result).toMatchObject({
      ok: true,
      response: { text: 'héllo 世界', costMicro: 9007199254740993n, finishReason: 'length' },
    });
  });

  it('takes the queue first, then the handler, then the default reply', async () => {
    provider.enqueue({ kind: 'json', text: 'queued' });
    provider.setHandler((request) => ({ kind: 'json', text: `handled ${request.body?.callId}` }));

    const texts: string[] = [];
    for (let i = 0; i < 2; i += 1) {
      const result = await call({ stream: false });
      texts.push(result.ok ? result.response.text : 'failed');
    }
    expect(texts).toEqual(['queued', 'handled job-7-a2-c1']);

    provider.setHandler(undefined);
    expect(await call({ stream: false })).toMatchObject({
      ok: true,
      response: { text: 'Hello, world' },
    });
  });

  it('sends 429 with Retry-After, 5xx and 4xx, and the gateway classifies each', async () => {
    provider.enqueue(
      { kind: 'status', status: 429, retryAfter: 7 },
      { kind: 'status', status: 503 },
      { kind: 'status', status: 400 },
    );

    expect(await call()).toMatchObject({ ok: false, outcome: 'rate_limited' });
    expect(await call()).toMatchObject({ ok: false, outcome: 'server_error' });
    expect(await call()).toMatchObject({ ok: false, outcome: 'client_error' });
    expect(sink.records().map((record) => record['outcome'])).toEqual([
      'rate_limited',
      'server_error',
      'client_error',
    ]);
  });

  it('truncates a stream mid-reply, cleanly or by dropping the socket', async () => {
    provider.enqueue(
      { kind: 'truncate', chunks: ['par'] },
      { kind: 'truncate', chunks: ['par'], abrupt: true },
    );

    expect(await call()).toMatchObject({ ok: false, outcome: 'stream_truncated' });
    expect(await call()).toMatchObject({ ok: false });
  });

  it('delivers an error event as server_error or client_error', async () => {
    provider.enqueue(
      { kind: 'error_event', retryable: true },
      { kind: 'error_event', retryable: false },
    );

    expect(await call()).toMatchObject({ ok: false, outcome: 'server_error' });
    expect(await call()).toMatchObject({ ok: false, outcome: 'client_error' });
  });

  it('calls the stream-start hook, and a stalled stream is cut by the idle deadline', async () => {
    provider.enqueue({ kind: 'stall', keepAliveEveryMs: 5, chunks: ['x'] });
    const started: string[] = [];
    provider.onStreamStart((request) => started.push(request.body?.callId ?? ''));

    const result = await call({ idleTimeoutMs: 60 });

    expect(result).toMatchObject({ ok: false, outcome: 'idle_timeout' });
    expect(started).toEqual(['job-7-a2-c1']);
    const deadline = Date.now() + 2000;
    while (provider.activeResponses > 0 && Date.now() < deadline) {
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    expect(provider.activeResponses).toBe(0);
    expect(provider.abortedResponses).toBe(1);
  });

  it('answers other paths with 404', async () => {
    const response = await fetch(`${provider.url}/other`, { method: 'POST', body: '{}' });
    expect(response.status).toBe(404);
  });
});
