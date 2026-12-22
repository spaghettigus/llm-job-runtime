import { closeSync, mkdirSync, openSync, writeSync } from 'node:fs';
import path from 'node:path';

export type CallOutcome =
  | 'ok'
  | 'rate_limited'
  | 'server_error'
  | 'stream_truncated'
  | 'idle_timeout'
  | 'client_error'
  | 'job_deadline'
  | 'aborted'
  | 'breaker_refused';

export type BreakerState = 'closed' | 'open_pacing' | 'open_refusing' | 'half_open';

/** One provider attempt. It never carries breaker state. */
export interface CallAttemptRecord {
  type: 'call_attempt';
  tsMs: number;
  jobId: string;
  callId: string;
  attempt: number;
  latencyMs: number;
  ttfcMs: number | null;
  inputTokens: number;
  outputTokens: number;
  /** What the provider said the call cost. 0 when it never said. */
  costMicro: bigint;
  /**
   * A guess at the input cost of a call that was sent and ended before the provider said what it cost.
   * Null for every other call, and when the gateway has no estimator. Nobody is charged for it.
   */
  estimatedCostMicro: bigint | null;
  outcome: CallOutcome;
}

export interface BreakerTransitionRecord {
  type: 'breaker_transition';
  tsMs: number;
  from: BreakerState;
  to: BreakerState;
  reason: string;
}

export type TelemetryRecord = CallAttemptRecord | BreakerTransitionRecord;

/** Receives one JSON document per call, without a trailing newline. */
export interface RecordSink {
  write(line: string): void;
}

/**
 * JSON text for plain data in which `bigint` is written as an exact integer literal. `JSON.stringify`
 * throws on `bigint`, and converting to `number` or a string would lose precision or change the type.
 */
export function stringifyJson(value: unknown): string {
  switch (typeof value) {
    case 'bigint':
      return value.toString();
    case 'number':
      if (!Number.isFinite(value)) {
        throw new RangeError('cannot serialize a non-finite number');
      }
      return JSON.stringify(value);
    case 'string':
    case 'boolean':
      return JSON.stringify(value);
    case 'object': {
      if (value === null) {
        return 'null';
      }
      if (Array.isArray(value)) {
        return `[${value.map((item) => (item === undefined ? 'null' : stringifyJson(item))).join(',')}]`;
      }
      const parts: string[] = [];
      for (const [key, item] of Object.entries(value as Record<string, unknown>)) {
        if (item !== undefined && typeof item !== 'function' && typeof item !== 'symbol') {
          parts.push(`${JSON.stringify(key)}:${stringifyJson(item)}`);
        }
      }
      return `{${parts.join(',')}}`;
    }
    default:
      throw new TypeError(`cannot serialize a value of type ${typeof value}`);
  }
}

/** The JSONL line for a record. `costMicro` is a bare integer, exact for every `bigint`. */
export function serializeRecord(record: TelemetryRecord): string {
  return stringifyJson(record);
}

export function emitRecord(sink: RecordSink, record: TelemetryRecord): void {
  sink.write(serializeRecord(record));
}

/** Keeps lines in memory, for tests. */
export class MemorySink implements RecordSink {
  readonly lines: string[] = [];

  write(line: string): void {
    this.lines.push(line);
  }

  /** Every line parsed as JSON. Integers above 2^53 lose precision here; read `lines` for those. */
  records(): Array<Record<string, unknown>> {
    return this.lines.map((line) => JSON.parse(line) as Record<string, unknown>);
  }
}

/**
 * Appends one line per record to a file. Each line is written to the file at once, so a process
 * that is killed loses nothing it already reported.
 */
export class JsonlFileSink implements RecordSink {
  private fd: number | null;

  constructor(filePath: string) {
    mkdirSync(path.dirname(filePath), { recursive: true });
    this.fd = openSync(filePath, 'a');
  }

  write(line: string): void {
    if (this.fd === null) {
      throw new Error('JsonlFileSink is closed');
    }
    writeSync(this.fd, `${line}\n`);
  }

  close(): void {
    if (this.fd !== null) {
      closeSync(this.fd);
      this.fd = null;
    }
  }
}

/** Writes one line per record to a writable stream such as `process.stdout`. */
export class StreamSink implements RecordSink {
  constructor(private readonly stream: { write(chunk: string): unknown }) {}

  write(line: string): void {
    this.stream.write(`${line}\n`);
  }
}
