import { existsSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import pg from 'pg';
import type { Pool, QueryResultRow } from 'pg';
import type {
  AdmitResult,
  ClaimedJob,
  FinishInput,
  FinishResult,
  InvariantViolation,
  JobRow,
  JobState,
  RenewResult,
  WalletSnapshot,
} from './types.js';

const INT8_OID = 20;

/**
 * Per-query type parsers. `int8` (`bigint`) becomes a JS `bigint`, never a lossy `number`. Passing
 * this on every query keeps the behaviour independent of how the caller built the pool and avoids
 * changing pg's process-wide parsers.
 */
const TYPES = {
  getTypeParser: ((oid: number, format?: 'text' | 'binary') =>
    oid === INT8_OID
      ? (value: string) => BigInt(value)
      : pg.types.getTypeParser(oid, format)) as typeof pg.types.getTypeParser,
};

/** Finds the repository's `sql/` directory by walking up from this module. */
function defaultSqlDir(): string {
  let dir = path.dirname(fileURLToPath(import.meta.url));
  for (let i = 0; i < 6; i += 1) {
    const candidate = path.join(dir, 'sql');
    if (existsSync(path.join(candidate, 'schema.sql'))) {
      return candidate;
    }
    dir = path.dirname(dir);
  }
  throw new Error('could not locate the sql/ directory; pass sqlDir explicitly');
}

/** Creates a pool whose connections parse `int8` as `bigint`. */
export function createPool(connectionString: string, options: pg.PoolConfig = {}): Pool {
  return new pg.Pool({ ...options, connectionString, types: TYPES });
}

/** Runs one SQL file (possibly many statements) against the pool. */
export async function applySqlFile(pool: Pool, filePath: string): Promise<void> {
  const sql = await readFile(filePath, 'utf8');
  await pool.query(sql);
}

/** Loads `schema.sql` and `functions.sql`. Both are safe to run again. */
export async function applySchema(pool: Pool, sqlDir: string = defaultSqlDir()): Promise<void> {
  await applySqlFile(pool, path.join(sqlDir, 'schema.sql'));
  await applySqlFile(pool, path.join(sqlDir, 'functions.sql'));
}

type Row = QueryResultRow;

function str(row: Row, key: string): string {
  const value: unknown = row[key];
  if (typeof value !== 'string') {
    throw new Error(`expected string for ${key}, got ${typeof value}`);
  }
  return value;
}

function strOrNull(row: Row, key: string): string | null {
  const value: unknown = row[key];
  return value === null || value === undefined ? null : str(row, key);
}

function big(row: Row, key: string): bigint {
  const value: unknown = row[key];
  if (typeof value !== 'bigint') {
    throw new Error(`expected bigint for ${key}, got ${typeof value}`);
  }
  return value;
}

function int(row: Row, key: string): number {
  const value: unknown = row[key];
  if (typeof value !== 'number') {
    throw new Error(`expected number for ${key}, got ${typeof value}`);
  }
  return value;
}

function date(row: Row, key: string): Date {
  const value: unknown = row[key];
  if (!(value instanceof Date)) {
    throw new Error(`expected Date for ${key}`);
  }
  return value;
}

function dateOrNull(row: Row, key: string): Date | null {
  const value: unknown = row[key];
  return value === null || value === undefined ? null : date(row, key);
}

function only(rows: Row[]): Row {
  const row = rows[0];
  if (row === undefined) {
    throw new Error('expected one row, got none');
  }
  return row;
}

/** Typed wrapper over the SQL functions. Every call is one `READ COMMITTED` transaction. */
export class RuntimeStore {
  readonly pool: Pool;

  constructor(pool: Pool) {
    this.pool = pool;
  }

  /** Runs one statement in its own explicit `READ COMMITTED` transaction. */
  private async run(text: string, values: unknown[] = []): Promise<Row[]> {
    const client = await this.pool.connect();
    let destroy = false;
    try {
      await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');
      try {
        const result = await client.query({ text, values, types: TYPES });
        await client.query('COMMIT');
        return result.rows as Row[];
      } catch (error) {
        try {
          await client.query('ROLLBACK');
        } catch {
          destroy = true;
        }
        throw error;
      }
    } finally {
      client.release(destroy);
    }
  }

  async createOrg(id: string, maxRunning: number): Promise<void> {
    await this.run('INSERT INTO org (id, max_running) VALUES ($1, $2)', [id, maxRunning]);
  }

  /** Creates the member and its zero-balance wallet together. */
  async createMember(id: string, maxRunning: number, orgId: string | null = null): Promise<void> {
    await this.run(
      `WITH m AS (
         INSERT INTO member (id, org_id, max_running) VALUES ($1, $2, $3) RETURNING id
       )
       INSERT INTO wallet (member_id) SELECT id FROM m`,
      [id, orgId, maxRunning],
    );
  }

  async grantCredit(memberId: string, amountMicro: bigint): Promise<bigint> {
    const rows = await this.run('SELECT grant_credit($1, $2) AS balance_micro', [
      memberId,
      amountMicro,
    ]);
    return big(only(rows), 'balance_micro');
  }

  async admitJob(memberId: string, holdMicro: bigint, maxAttempts = 3): Promise<AdmitResult> {
    const rows = await this.run('SELECT status, job_id FROM admit_job($1, $2, $3)', [
      memberId,
      holdMicro,
      maxAttempts,
    ]);
    const row = only(rows);
    const status = str(row, 'status');
    switch (status) {
      case 'admitted':
        return { status, jobId: big(row, 'job_id') };
      case 'member_cap':
      case 'org_cap':
      case 'insufficient_balance':
        return { status };
      default:
        throw new Error(`unexpected admit_job status ${status}`);
    }
  }

  async claimJob(leaseMs: number, now?: Date): Promise<ClaimedJob | null> {
    if (!Number.isFinite(leaseMs)) {
      throw new RangeError(`claimJob: leaseMs must be finite, got ${leaseMs}`);
    }
    const rows = await this.run(
      `SELECT job_id, member_id, org_id, hold_micro, attempt, max_attempts, lease_until
       FROM claim_job($1::double precision * interval '1 millisecond', COALESCE($2::timestamptz, now()))`,
      [leaseMs, now ?? null],
    );
    const row = rows[0];
    if (row === undefined) {
      return null;
    }
    return {
      jobId: big(row, 'job_id'),
      memberId: str(row, 'member_id'),
      orgId: strOrNull(row, 'org_id'),
      holdMicro: big(row, 'hold_micro'),
      attempt: int(row, 'attempt'),
      maxAttempts: int(row, 'max_attempts'),
      leaseUntil: date(row, 'lease_until'),
    };
  }

  async renewLease(
    jobId: bigint,
    attempt: number,
    leaseMs: number,
    now?: Date,
  ): Promise<RenewResult> {
    if (!Number.isFinite(leaseMs)) {
      throw new RangeError(`renewLease: leaseMs must be finite, got ${leaseMs}`);
    }
    const rows = await this.run(
      `SELECT status, lease_until
       FROM renew_lease($1, $2, $3::double precision * interval '1 millisecond',
                        COALESCE($4::timestamptz, now()))`,
      [jobId, attempt, leaseMs, now ?? null],
    );
    const row = only(rows);
    return str(row, 'status') === 'ok'
      ? { status: 'ok', leaseUntil: date(row, 'lease_until') }
      : { status: 'stale' };
  }

  async recordUsage(
    jobId: bigint,
    attempt: number,
    callId: string,
    costMicro: bigint,
  ): Promise<'recorded' | 'duplicate'> {
    const rows = await this.run('SELECT record_usage($1, $2, $3, $4) AS outcome', [
      jobId,
      attempt,
      callId,
      costMicro,
    ]);
    const outcome = str(only(rows), 'outcome');
    if (outcome !== 'recorded' && outcome !== 'duplicate') {
      throw new Error(`unexpected record_usage outcome ${outcome}`);
    }
    return outcome;
  }

  async finishJob(
    jobId: bigint,
    attempt: number,
    outcome: FinishInput,
    now?: Date,
  ): Promise<FinishResult> {
    const result = outcome.succeeded ? (outcome.result ?? null) : null;
    const failure = outcome.succeeded ? null : outcome.failure;
    const rows = await this.run(
      `SELECT status, charged_micro, absorbed_micro
       FROM finish_job($1, $2, $3, $4::jsonb, $5, COALESCE($6::timestamptz, now()))`,
      [
        jobId,
        attempt,
        outcome.succeeded,
        result === null ? null : JSON.stringify(result),
        failure,
        now ?? null,
      ],
    );
    const row = only(rows);
    return str(row, 'status') === 'ok'
      ? {
          status: 'ok',
          chargedMicro: big(row, 'charged_micro'),
          absorbedMicro: big(row, 'absorbed_micro'),
        }
      : { status: 'stale' };
  }

  async sweepJob(now?: Date): Promise<bigint | null> {
    const rows = await this.run('SELECT sweep_job(COALESCE($1::timestamptz, now())) AS job_id', [
      now ?? null,
    ]);
    const value: unknown = only(rows)['job_id'];
    return value === null ? null : big(only(rows), 'job_id');
  }

  /** Runs `sql/invariants.sql`. An empty array means every invariant holds. */
  async checkInvariants(sqlDir: string = defaultSqlDir()): Promise<InvariantViolation[]> {
    const sql = await readFile(path.join(sqlDir, 'invariants.sql'), 'utf8');
    const result = await this.pool.query({ text: sql, types: TYPES });
    return (result.rows as Row[]).map((row) => ({
      invariant: str(row, 'invariant'),
      detail: str(row, 'detail'),
    }));
  }

  async getWallet(memberId: string): Promise<WalletSnapshot | null> {
    const rows = await this.run(
      'SELECT member_id, balance_micro, held_micro FROM wallet WHERE member_id = $1',
      [memberId],
    );
    const row = rows[0];
    return row === undefined
      ? null
      : {
          memberId: str(row, 'member_id'),
          balanceMicro: big(row, 'balance_micro'),
          heldMicro: big(row, 'held_micro'),
        };
  }

  async getJob(jobId: bigint): Promise<JobRow | null> {
    const rows = await this.run('SELECT * FROM job WHERE id = $1', [jobId]);
    const row = rows[0];
    return row === undefined
      ? null
      : {
          id: big(row, 'id'),
          memberId: str(row, 'member_id'),
          orgId: strOrNull(row, 'org_id'),
          state: str(row, 'state') as JobState,
          holdMicro: big(row, 'hold_micro'),
          attempt: int(row, 'attempt'),
          maxAttempts: int(row, 'max_attempts'),
          leaseUntil: dateOrNull(row, 'lease_until'),
          result: row['result'] as unknown,
          failure: strOrNull(row, 'failure'),
          createdAt: date(row, 'created_at'),
          updatedAt: date(row, 'updated_at'),
          finishedAt: dateOrNull(row, 'finished_at'),
        };
  }

  async close(): Promise<void> {
    await this.pool.end();
  }
}
