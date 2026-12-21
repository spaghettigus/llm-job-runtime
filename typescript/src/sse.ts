export interface ModelResponse {
  text: string;
  inputTokens: number;
  outputTokens: number;
  costMicro: bigint;
  finishReason: 'stop' | 'length';
}

export interface SseUsage {
  inputTokens: number;
  outputTokens: number;
  costMicro: bigint;
}

export interface SseErrorInfo {
  code: string;
  message: string;
  retryable: boolean;
}

export interface SseCallbacks {
  /** A comment line (`: ...`), or `event: ping` / `event: keepalive`. */
  onKeepAlive?: () => void;
  /**
   * Every `content_delta`, including one with empty text. Only a delta with `text.length > 0` is
   * meaningful content: callers reset their idle timer and record time to first content for those
   * alone.
   */
  onContentDelta?: (text: string) => void;
  onUsage?: (usage: SseUsage) => void;
  onDone?: (done: { finishReason: 'stop' | 'length' }) => void;
  onError?: (error: SseErrorInfo) => void;
}

/** Why a stream did not produce a reply. `retryable` is true for `server_error` and `stream_truncated`. */
export interface SseFailure extends SseErrorInfo {
  outcome: 'server_error' | 'client_error' | 'stream_truncated';
}

export type SseResult = { ok: true; response: ModelResponse } | { ok: false; error: SseFailure };

export type ByteSource = AsyncIterable<Uint8Array> | ReadableStream<Uint8Array>;

/** Iterates the chunks of either kind of byte source, releasing a `ReadableStream` when done. */
export async function* iterateBytes(source: ByteSource): AsyncGenerator<Uint8Array> {
  if (typeof (source as ReadableStream<Uint8Array>).getReader === 'function') {
    const reader = (source as ReadableStream<Uint8Array>).getReader();
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (done) {
          return;
        }
        yield value;
      }
    } finally {
      reader.cancel().catch(() => undefined);
    }
  } else {
    yield* source as AsyncIterable<Uint8Array>;
  }
}

class ProtocolError extends Error {}

function asObject(data: string, event: string): Record<string, unknown> {
  let parsed: unknown;
  try {
    parsed = JSON.parse(
      data,
      function (key: string, value: unknown, context?: { source?: string }) {
        if (
          key === 'costMicro' &&
          typeof value === 'number' &&
          context?.source !== undefined &&
          /^\d+$/.test(context.source)
        ) {
          return BigInt(context.source);
        }
        return value;
      },
    );
  } catch {
    throw new ProtocolError(`event ${event}: data is not valid JSON`);
  }
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) {
    throw new ProtocolError(`event ${event}: data is not a JSON object`);
  }
  return parsed as Record<string, unknown>;
}

function count(value: unknown, field: string): number {
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    throw new ProtocolError(`usage.${field} must be a non-negative integer`);
  }
  return value;
}

/** Reads a cost as an exact `bigint`, from a JSON integer or a decimal string. */
export function parseCostMicro(value: unknown): bigint {
  if (typeof value === 'bigint' && value >= 0n) {
    return value;
  }
  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) {
    return BigInt(value);
  }
  if (typeof value === 'string' && /^\d+$/.test(value)) {
    return BigInt(value);
  }
  throw new ProtocolError('costMicro must be a non-negative integer or a decimal string');
}

/** Parses a non-streamed JSON reply body. Integers in `costMicro` stay exact beyond 2^53. */
export function parseJsonReply(text: string): ModelResponse {
  const body = asObject(text, 'json');
  const finishReason = body['finishReason'];
  if (typeof body['text'] !== 'string') {
    throw new ProtocolError('text must be a string');
  }
  if (finishReason !== 'stop' && finishReason !== 'length') {
    throw new ProtocolError('finishReason must be "stop" or "length"');
  }
  return {
    text: body['text'],
    inputTokens: count(body['inputTokens'], 'inputTokens'),
    outputTokens: count(body['outputTokens'], 'outputTokens'),
    costMicro: parseCostMicro(body['costMicro']),
    finishReason,
  };
}

/**
 * Reads a server-sent event stream to its end and reassembles the reply a non-streamed call would
 * have returned. Chunks may split anywhere, including inside a multi-byte UTF-8 character or
 * between `\r` and `\n`. Lines end in `\n`, `\r\n` or `\r`.
 *
 * Failures are returned, not thrown: an `event: error` frame, a malformed frame, `event: done`
 * before `event: usage`, and a stream that ends before `event: done` (`stream_truncated`). Errors
 * raised by the source itself, such as an abort, propagate to the caller.
 */
export async function parseSseStream(
  source: ByteSource,
  callbacks: SseCallbacks = {},
): Promise<SseResult> {
  const decoder = new TextDecoder('utf-8');
  let buffer = '';
  let eventName: string | undefined;
  let dataLines: string[] = [];
  let text = '';
  let usage: SseUsage | undefined;
  let result: SseResult | undefined;
  /** Read through a function: TypeScript does not see the assignments made in the closures. */
  const finished = (): SseResult | undefined => result;

  const fail = (error: SseFailure): void => {
    callbacks.onError?.({ code: error.code, message: error.message, retryable: error.retryable });
    result = { ok: false, error };
  };

  const dispatch = (): void => {
    const name = eventName ?? 'message';
    const data = dataLines.join('\n');
    const pending = eventName !== undefined || dataLines.length > 0;
    eventName = undefined;
    dataLines = [];
    if (!pending) {
      return;
    }
    try {
      switch (name) {
        case 'ping':
        case 'keepalive':
          callbacks.onKeepAlive?.();
          break;
        case 'content_delta': {
          const body = asObject(data, name);
          if (typeof body['text'] !== 'string') {
            throw new ProtocolError('content_delta.text must be a string');
          }
          text += body['text'];
          callbacks.onContentDelta?.(body['text']);
          break;
        }
        case 'usage': {
          const body = asObject(data, name);
          usage = {
            inputTokens: count(body['inputTokens'], 'inputTokens'),
            outputTokens: count(body['outputTokens'], 'outputTokens'),
            costMicro: parseCostMicro(body['costMicro']),
          };
          callbacks.onUsage?.(usage);
          break;
        }
        case 'done': {
          const body = asObject(data, name);
          const finishReason = body['finishReason'];
          if (finishReason !== 'stop' && finishReason !== 'length') {
            throw new ProtocolError('done.finishReason must be "stop" or "length"');
          }
          if (usage === undefined) {
            throw new ProtocolError('event done arrived before event usage');
          }
          callbacks.onDone?.({ finishReason });
          result = { ok: true, response: { text, ...usage, finishReason } };
          break;
        }
        case 'error': {
          const body = asObject(data, name);
          const code = typeof body['code'] === 'string' ? body['code'] : 'provider_error';
          const message = typeof body['message'] === 'string' ? body['message'] : '';
          const retryable = body['retryable'] === true;
          fail({
            outcome: retryable ? 'server_error' : 'client_error',
            code,
            message,
            retryable,
          });
          break;
        }
        default:
          break;
      }
    } catch (error) {
      if (!(error instanceof ProtocolError)) {
        throw error;
      }
      fail({
        outcome: 'server_error',
        code: 'protocol_error',
        message: error.message,
        retryable: true,
      });
    }
  };

  const handleLine = (line: string): void => {
    if (line === '') {
      dispatch();
    } else if (line.startsWith(':')) {
      callbacks.onKeepAlive?.();
    } else {
      const colon = line.indexOf(':');
      const field = colon === -1 ? line : line.slice(0, colon);
      let value = colon === -1 ? '' : line.slice(colon + 1);
      if (value.startsWith(' ')) {
        value = value.slice(1);
      }
      if (field === 'event') {
        eventName = value;
      } else if (field === 'data') {
        dataLines.push(value);
      }
    }
  };

  /** Splits complete lines off `buffer`. A trailing `\r` waits for the next chunk unless final. */
  const drain = (final: boolean): void => {
    let start = 0;
    while (finished() === undefined) {
      let end = start;
      while (end < buffer.length && buffer[end] !== '\n' && buffer[end] !== '\r') {
        end += 1;
      }
      if (end >= buffer.length || (buffer[end] === '\r' && end === buffer.length - 1 && !final)) {
        break;
      }
      const line = buffer.slice(start, end);
      start = end + (buffer[end] === '\r' && buffer[end + 1] === '\n' ? 2 : 1);
      handleLine(line);
    }
    buffer = buffer.slice(start);
  };

  for await (const chunk of iterateBytes(source)) {
    buffer += decoder.decode(chunk, { stream: true });
    drain(false);
    const early = finished();
    if (early !== undefined) {
      return early;
    }
  }
  buffer += decoder.decode();
  drain(true);
  const settled = finished();
  if (settled !== undefined) {
    return settled;
  }
  const truncated: SseFailure = {
    outcome: 'stream_truncated',
    code: 'stream_truncated',
    message: 'stream ended before event: done',
    retryable: true,
  };
  fail(truncated);
  return { ok: false, error: truncated };
}
