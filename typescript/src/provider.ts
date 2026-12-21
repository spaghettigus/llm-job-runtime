import { createServer } from 'node:http';
import type { IncomingHttpHeaders, IncomingMessage, Server, ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { stringifyJson } from './telemetry.js';

export interface ProviderRequest {
  method: string;
  path: string;
  headers: IncomingHttpHeaders;
  /** The `accept` header: `text/event-stream` or `application/json`. */
  accept: string;
  /** The parsed request body, or null when it was not a JSON object. */
  body: { jobId: string; attempt: number; callId: string; prompt: string } | null;
}

interface UsageSpec {
  inputTokens?: number;
  outputTokens?: number;
  /** Defaults to 2500. */
  costMicro?: bigint | number;
  /** Send `costMicro` as a decimal string in the `usage` event instead of an integer. */
  costAsString?: boolean;
  finishReason?: 'stop' | 'length';
}

/** A normal streamed reply. */
export interface StreamReply extends UsageSpec {
  kind: 'stream';
  /** Content pieces, one `content_delta` each. Defaults to `['Hello', ', world']`. */
  chunks?: string[];
  /** Real milliseconds before each piece. */
  chunkDelayMs?: number;
  /** Real milliseconds before the first byte of the response. */
  initialDelayMs?: number;
  /** `: keep-alive` comments sent before the first content piece. */
  leadingKeepAlives?: number;
  lineEnding?: '\n' | '\r\n';
}

/** A non-streamed JSON reply. */
export interface JsonReply extends UsageSpec {
  kind: 'json';
  text?: string;
  delayMs?: number;
}

/** Streams the given content, then sends keep-alives forever and never finishes. */
export interface StallReply {
  kind: 'stall';
  chunks?: string[];
  keepAliveEveryMs?: number;
  keepAliveStyle?: 'comment' | 'ping';
}

/** An HTTP error status, such as 429 with `Retry-After`, 500 or 400. */
export interface StatusReply {
  kind: 'status';
  status: number;
  /** Integer seconds or an HTTP date. */
  retryAfter?: string | number;
  body?: string;
  delayMs?: number;
}

/** Sends some content and ends the stream without `event: done`. */
export interface TruncateReply {
  kind: 'truncate';
  chunks?: string[];
  chunkDelayMs?: number;
  /** Destroy the socket instead of ending the response cleanly. */
  abrupt?: boolean;
}

/** Streams some content, then an `event: error` frame. */
export interface ErrorEventReply {
  kind: 'error_event';
  code?: string;
  message?: string;
  retryable: boolean;
  chunks?: string[];
}

export type ScriptedReply =
  StreamReply | JsonReply | StallReply | StatusReply | TruncateReply | ErrorEventReply;

export type ReplyHandler = (request: ProviderRequest) => ScriptedReply | Promise<ScriptedReply>;

export interface ScriptedProviderOptions {
  host?: string;
  /** Defaults to 0, which picks a free port. */
  port?: number;
}

const DEFAULT_CHUNKS = ['Hello', ', world'];

/**
 * A local HTTP server that speaks `POST /v1/generate` (`spec/gateway.md` section 7) and answers
 * with scripted replies. Each request takes the next queued reply, or else asks the handler, or
 * else gets a normal reply in the format its `accept` header asks for. It runs on real time.
 */
export class ScriptedProvider {
  /** Every request received, in order. */
  readonly requests: ProviderRequest[] = [];
  /** Responses whose connection closed before the response finished. */
  abortedResponses = 0;
  private readonly queue: Array<ScriptedReply | ReplyHandler> = [];
  private handler: ReplyHandler | undefined;
  private streamStartHooks: Array<(request: ProviderRequest) => void> = [];
  private openResponses = 0;

  private constructor(private readonly server: Server) {
    server.on('request', (req, res) => {
      void this.serve(req, res);
    });
  }

  static async start(options: ScriptedProviderOptions = {}): Promise<ScriptedProvider> {
    const server = createServer();
    const provider = new ScriptedProvider(server);
    await new Promise<void>((resolve, reject) => {
      server.once('error', reject);
      server.listen(options.port ?? 0, options.host ?? '127.0.0.1', () => {
        server.off('error', reject);
        resolve();
      });
    });
    return provider;
  }

  get url(): string {
    const address = this.server.address() as AddressInfo;
    const host = address.family === 'IPv6' ? `[${address.address}]` : address.address;
    return `http://${host}:${address.port}`;
  }

  get requestCount(): number {
    return this.requests.length;
  }

  /** Responses currently being served. A stalled stream stays open until the client leaves. */
  get activeResponses(): number {
    return this.openResponses;
  }

  /** Queues replies (or functions that choose one) for the next requests, in order. */
  enqueue(...replies: Array<ScriptedReply | ReplyHandler>): this {
    this.queue.push(...replies);
    return this;
  }

  /** Chooses the reply for every request that finds the queue empty. */
  setHandler(handler: ReplyHandler | undefined): this {
    this.handler = handler;
    return this;
  }

  /** Calls `hook` when a stream begins, after its headers are flushed. */
  onStreamStart(hook: (request: ProviderRequest) => void): this {
    this.streamStartHooks.push(hook);
    return this;
  }

  reset(): void {
    this.requests.length = 0;
    this.queue.length = 0;
    this.handler = undefined;
    this.streamStartHooks = [];
    this.abortedResponses = 0;
  }

  async close(): Promise<void> {
    this.server.closeAllConnections();
    await new Promise<void>((resolve) => {
      this.server.close(() => resolve());
    });
  }

  private async serve(req: IncomingMessage, res: ServerResponse): Promise<void> {
    this.openResponses += 1;
    res.once('close', () => {
      this.openResponses -= 1;
      if (!res.writableFinished) {
        this.abortedResponses += 1;
      }
    });
    try {
      const raw = await readBody(req);
      const path = (req.url ?? '').split('?')[0] ?? '';
      const request: ProviderRequest = {
        method: req.method ?? '',
        path,
        headers: req.headers,
        accept: String(req.headers['accept'] ?? ''),
        body: parseBody(raw),
      };
      this.requests.push(request);
      if (request.method !== 'POST' || request.path !== '/v1/generate') {
        res.writeHead(404, { 'content-type': 'text/plain' }).end('not found');
        return;
      }
      if (request.body === null) {
        res.writeHead(400, { 'content-type': 'text/plain' }).end('bad request');
        return;
      }
      await this.reply(request, res, await this.next(request));
    } catch (error) {
      if (!res.headersSent) {
        res.writeHead(500, { 'content-type': 'text/plain' });
      }
      res.end(error instanceof Error ? error.message : String(error));
    }
  }

  private async next(request: ProviderRequest): Promise<ScriptedReply> {
    const queued = this.queue.shift();
    const chosen = queued ?? this.handler;
    if (chosen !== undefined) {
      return typeof chosen === 'function' ? await chosen(request) : chosen;
    }
    return request.accept.includes('application/json') &&
      !request.accept.includes('text/event-stream')
      ? { kind: 'json' }
      : { kind: 'stream' };
  }

  private async reply(
    request: ProviderRequest,
    res: ServerResponse,
    reply: ScriptedReply,
  ): Promise<void> {
    /** Waits `ms` of real time. Returns false if the client left first. */
    const wait = (ms: number): Promise<boolean> =>
      ms <= 0
        ? Promise.resolve(!res.destroyed)
        : new Promise<boolean>((resolve) => {
            const onClose = (): void => {
              clearTimeout(timer);
              resolve(false);
            };
            const timer = setTimeout(() => {
              res.off('close', onClose);
              resolve(true);
            }, ms);
            res.once('close', onClose);
          });

    const openStream = (): void => {
      res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache' });
      res.flushHeaders();
      for (const hook of this.streamStartHooks) {
        hook(request);
      }
    };
    const frame = (eol: string, event: string, data: unknown): string =>
      `event: ${event}${eol}data: ${stringifyJson(data)}${eol}${eol}`;
    const delta = (eol: string, text: string): string => frame(eol, 'content_delta', { text });

    switch (reply.kind) {
      case 'status': {
        if (!(await wait(reply.delayMs ?? 0))) {
          return;
        }
        const headers: Record<string, string> = { 'content-type': 'text/plain' };
        if (reply.retryAfter !== undefined) {
          headers['retry-after'] = String(reply.retryAfter);
        }
        res.writeHead(reply.status, headers).end(reply.body ?? `status ${reply.status}`);
        return;
      }
      case 'json': {
        if (!(await wait(reply.delayMs ?? 0))) {
          return;
        }
        const body = {
          text: reply.text ?? DEFAULT_CHUNKS.join(''),
          inputTokens: reply.inputTokens ?? 10,
          outputTokens: reply.outputTokens ?? 5,
          costMicro: BigInt(reply.costMicro ?? 2500),
          finishReason: reply.finishReason ?? 'stop',
        };
        res.writeHead(200, { 'content-type': 'application/json' }).end(stringifyJson(body));
        return;
      }
      case 'stream': {
        const eol = reply.lineEnding ?? '\n';
        if (!(await wait(reply.initialDelayMs ?? 0))) {
          return;
        }
        openStream();
        for (let i = 0; i < (reply.leadingKeepAlives ?? 0); i += 1) {
          res.write(`: keep-alive${eol}${eol}`);
        }
        for (const text of reply.chunks ?? DEFAULT_CHUNKS) {
          if (!(await wait(reply.chunkDelayMs ?? 0))) {
            return;
          }
          res.write(delta(eol, text));
        }
        const cost = BigInt(reply.costMicro ?? 2500);
        res.write(
          frame(eol, 'usage', {
            inputTokens: reply.inputTokens ?? 10,
            outputTokens: reply.outputTokens ?? 5,
            costMicro: reply.costAsString === true ? cost.toString() : cost,
          }),
        );
        res.end(frame(eol, 'done', { finishReason: reply.finishReason ?? 'stop' }));
        return;
      }
      case 'stall': {
        openStream();
        for (const text of reply.chunks ?? []) {
          res.write(delta('\n', text));
        }
        const pingFrame =
          reply.keepAliveStyle === 'ping' ? 'event: ping\ndata: {}\n\n' : ': keep-alive\n\n';
        while (await wait(reply.keepAliveEveryMs ?? 100)) {
          res.write(pingFrame);
        }
        return;
      }
      case 'truncate': {
        openStream();
        for (const text of reply.chunks ?? DEFAULT_CHUNKS) {
          if (!(await wait(reply.chunkDelayMs ?? 0))) {
            return;
          }
          res.write(delta('\n', text));
        }
        if (reply.abrupt === true) {
          res.destroy();
        } else {
          res.end();
        }
        return;
      }
      case 'error_event': {
        openStream();
        for (const text of reply.chunks ?? []) {
          res.write(delta('\n', text));
        }
        res.end(
          frame('\n', 'error', {
            code: reply.code ?? (reply.retryable ? 'overloaded' : 'invalid_request'),
            message: reply.message ?? 'scripted error',
            retryable: reply.retryable,
          }),
        );
        return;
      }
    }
  }
}

function readBody(req: IncomingMessage): Promise<string> {
  return new Promise<string>((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on('data', (chunk: Buffer) => chunks.push(chunk));
    req.once('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.once('error', reject);
  });
}

function parseBody(raw: string): ProviderRequest['body'] {
  try {
    const parsed: unknown = JSON.parse(raw);
    if (typeof parsed !== 'object' || parsed === null) {
      return null;
    }
    const body = parsed as Record<string, unknown>;
    if (
      typeof body['jobId'] !== 'string' ||
      typeof body['attempt'] !== 'number' ||
      typeof body['callId'] !== 'string' ||
      typeof body['prompt'] !== 'string'
    ) {
      return null;
    }
    return {
      jobId: body['jobId'],
      attempt: body['attempt'],
      callId: body['callId'],
      prompt: body['prompt'],
    };
  } catch {
    return null;
  }
}
