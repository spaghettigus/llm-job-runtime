import path from 'node:path';
import { fileURLToPath } from 'node:url';
import type { Pool, PoolClient } from 'pg';
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { RuntimeStore, applySchema, applySqlFile, createPool } from '../src/index.js';
import type { FinishResult } from '../src/index.js';

const databaseUrl = process.env['DATABASE_URL'];
if (databaseUrl === undefined || databaseUrl === '') {
  throw new Error('DATABASE_URL is required; run via scripts/with-pg.sh or set it explicitly');
}

const SQL_DIR = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../../sql');
const BROKEN_FILES = [
  'admit_no_advisory_lock.sql',
  'admit_no_org_lock.sql',
  'finish_no_wallet_lock.sql',
  'usage_no_job_lock.sql',
  'finish_no_attempt_check.sql',
  'sweep_no_recheck.sql',
];

const T0 = new Date('2030-01-01T00:00:00.000Z');
const at = (ms: number): Date => new Date(T0.getTime() + ms);

let pool: Pool;
let store: RuntimeStore;
let skipInvariantCheck = false;

async function resetDatabase(): Promise<void> {
  await pool.query(
    'TRUNCATE ledger_entry, usage, job, wallet, member, org RESTART IDENTITY CASCADE',
  );
}

async function withClient<T>(fn: (client: PoolClient) => Promise<T>): Promise<T> {
  const client = await pool.connect();
  try {
    return await fn(client);
  } finally {
    client.release();
  }
}

/** Creates a member (and wallet) and optionally grants credit. */
async function makeMember(
  id: string,
  maxRunning: number,
  balance: bigint = 0n,
  orgId: string | null = null,
): Promise<void> {
  await store.createMember(id, maxRunning, orgId);
  if (balance > 0n) {
    await store.grantCredit(id, balance);
  }
}

async function admit(memberId: string, hold: bigint, maxAttempts = 3): Promise<bigint> {
  const result = await store.admitJob(memberId, hold, maxAttempts);
  if (result.status !== 'admitted') {
    throw new Error(`expected admitted, got ${result.status}`);
  }
  return result.jobId;
}

function ok(result: FinishResult): { chargedMicro: bigint; absorbedMicro: bigint } {
  if (result.status !== 'ok') {
    throw new Error('expected finish ok, got stale');
  }
  return result;
}

interface UsageRow {
  call_id: string;
  attempt: number;
  cost_micro: bigint;
  charged_micro: bigint | null;
}

async function usageRows(jobId: bigint): Promise<UsageRow[]> {
  const result = await pool.query<UsageRow>(
    'SELECT call_id, attempt, cost_micro, charged_micro FROM usage WHERE job_id = $1 ORDER BY id',
    [jobId],
  );
  return result.rows;
}

async function ledger(memberId: string): Promise<{ kind: string; amount_micro: bigint }[]> {
  const result = await pool.query<{ kind: string; amount_micro: bigint }>(
    'SELECT kind, amount_micro FROM ledger_entry WHERE member_id = $1 ORDER BY id',
    [memberId],
  );
  return result.rows;
}

async function chargeEntries(jobId: bigint): Promise<bigint[]> {
  const result = await pool.query<{ amount_micro: bigint }>(
    "SELECT amount_micro FROM ledger_entry WHERE job_id = $1 AND kind = 'charge'",
    [jobId],
  );
  return result.rows.map((row) => row.amount_micro);
}

async function wallet(memberId: string): Promise<{ balance: bigint; held: bigint }> {
  const snapshot = await store.getWallet(memberId);
  if (snapshot === null) {
    throw new Error(`no wallet for ${memberId}`);
  }
  return { balance: snapshot.balanceMicro, held: snapshot.heldMicro };
}

/**
 * Attempt 1 expires, the job is claimed again as attempt 2, and attempt 1 then tries to finish.
 * Returns the job id and the late finisher's result.
 */
async function lateFinisherScenario(): Promise<{ jobId: bigint; late: FinishResult }> {
  await makeMember('late', 5, 1_000n);
  const jobId = await admit('late', 100n);
  const first = await store.claimJob(1_000, at(0));
  expect(first?.attempt).toBe(1);
  await store.recordUsage(jobId, 1, 'late-call-1', 10n);
  const second = await store.claimJob(1_000, at(2_000));
  expect(second?.attempt).toBe(2);
  const late = await store.finishJob(jobId, 1, { succeeded: true, result: 'late' }, at(2_500));
  return { jobId, late };
}

beforeAll(async () => {
  pool = createPool(databaseUrl as string, { max: 20 });
  store = new RuntimeStore(pool);
  await applySchema(pool, SQL_DIR);
});

afterAll(async () => {
  await store.close();
});

beforeEach(async () => {
  skipInvariantCheck = false;
  await resetDatabase();
});

afterEach(async () => {
  if (!skipInvariantCheck) {
    expect(await store.checkInvariants(SQL_DIR)).toEqual([]);
  }
});

describe('schema', () => {
  it('applies cleanly a second time', async () => {
    await applySchema(pool, SQL_DIR);
  });

  it('parses bigint columns as bigint without losing precision', async () => {
    await makeMember('big', 1);
    const huge = 9_007_199_254_740_993n; // 2^53 + 1
    expect(await store.grantCredit('big', huge)).toBe(huge);
    expect((await wallet('big')).balance).toBe(huge);
  });
});

describe('grant_credit', () => {
  it('adds a positive grant and the wallet matches the ledger', async () => {
    await makeMember('m', 1);
    expect(await store.grantCredit('m', 500n)).toBe(500n);
    expect(await store.grantCredit('m', 250n)).toBe(750n);
    expect(await wallet('m')).toEqual({ balance: 750n, held: 0n });
    expect(await ledger('m')).toEqual([
      { kind: 'grant', amount_micro: 500n },
      { kind: 'grant', amount_micro: 250n },
    ]);
  });

  it('rejects zero and negative amounts', async () => {
    await makeMember('m', 1);
    await expect(store.grantCredit('m', 0n)).rejects.toThrow(/amount must be positive/);
    await expect(store.grantCredit('m', -5n)).rejects.toThrow(/amount must be positive/);
    expect(await wallet('m')).toEqual({ balance: 0n, held: 0n });
    expect(await ledger('m')).toEqual([]);
  });

  it('rejects an unknown member', async () => {
    await expect(store.grantCredit('nobody', 10n)).rejects.toThrow(/no wallet/);
  });
});

describe('admit_job', () => {
  it('enforces the member cap for a member without an organisation', async () => {
    await makeMember('solo', 2, 1_000n);
    const a = await admit('solo', 100n);
    const b = await admit('solo', 100n);
    expect(b).toBeGreaterThan(a);
    expect(await store.admitJob('solo', 100n)).toEqual({ status: 'member_cap' });
    expect(await wallet('solo')).toEqual({ balance: 1_000n, held: 200n });
  });

  it('frees a cap slot once a job ends', async () => {
    await makeMember('solo', 1, 1_000n);
    const jobId = await admit('solo', 100n);
    expect(await store.admitJob('solo', 100n)).toEqual({ status: 'member_cap' });
    const claimed = await store.claimJob(1_000, at(0));
    expect(claimed?.jobId).toBe(jobId);
    ok(await store.finishJob(jobId, 1, { succeeded: true }, at(10)));
    await admit('solo', 100n);
  });

  it('enforces the organisation cap across members', async () => {
    await store.createOrg('org', 2);
    await makeMember('a', 5, 1_000n, 'org');
    await makeMember('b', 5, 1_000n, 'org');
    await makeMember('c', 5, 1_000n, 'org');
    await admit('a', 100n);
    await admit('b', 100n);
    expect(await store.admitJob('c', 100n)).toEqual({ status: 'org_cap' });
    expect(await wallet('c')).toEqual({ balance: 1_000n, held: 0n });
    expect(await wallet('a')).toEqual({ balance: 1_000n, held: 100n });
  });

  it('checks the member cap before the organisation cap', async () => {
    await store.createOrg('org', 1);
    await makeMember('a', 1, 1_000n, 'org');
    await admit('a', 10n);
    expect(await store.admitJob('a', 10n)).toEqual({ status: 'member_cap' });
  });

  it('leaves the wallet untouched when the balance is insufficient', async () => {
    await makeMember('poor', 5, 100n);
    expect(await store.admitJob('poor', 101n)).toEqual({ status: 'insufficient_balance' });
    expect(await wallet('poor')).toEqual({ balance: 100n, held: 0n });
    const jobs = await pool.query('SELECT 1 FROM job');
    expect(jobs.rowCount).toBe(0);
  });

  it('counts held money against the free balance', async () => {
    await makeMember('m', 5, 100n);
    await admit('m', 60n);
    expect(await store.admitJob('m', 60n)).toEqual({ status: 'insufficient_balance' });
    await admit('m', 40n);
    expect(await wallet('m')).toEqual({ balance: 100n, held: 100n });
  });

  it('allows a zero hold on an empty wallet', async () => {
    await makeMember('m', 1);
    const jobId = await admit('m', 0n);
    const job = await store.getJob(jobId);
    expect(job?.state).toBe('queued');
    expect(job?.holdMicro).toBe(0n);
    expect(await wallet('m')).toEqual({ balance: 0n, held: 0n });
  });

  it('records the member organisation and max attempts on the job', async () => {
    await store.createOrg('org', 3);
    await makeMember('m', 2, 100n, 'org');
    const jobId = await admit('m', 10n, 5);
    const job = await store.getJob(jobId);
    expect(job).toMatchObject({
      memberId: 'm',
      orgId: 'org',
      state: 'queued',
      attempt: 0,
      maxAttempts: 5,
      holdMicro: 10n,
      leaseUntil: null,
      finishedAt: null,
    });
  });

  it('rejects a zero cap for both member and organisation', async () => {
    await store.createOrg('zero-org', 0);
    await makeMember('zero-member', 0, 100n);
    await makeMember('in-zero-org', 2, 100n, 'zero-org');
    expect(await store.admitJob('zero-member', 10n)).toEqual({ status: 'member_cap' });
    expect(await store.admitJob('in-zero-org', 10n)).toEqual({ status: 'org_cap' });
  });

  it('rejects a negative hold, a zero attempt limit and an unknown member', async () => {
    await makeMember('m', 1, 100n);
    await expect(store.admitJob('m', -1n)).rejects.toThrow(/hold must be >= 0/);
    await expect(store.admitJob('m', 1n, 0)).rejects.toThrow(/max_attempts must be >= 1/);
    await expect(store.admitJob('ghost', 1n)).rejects.toThrow(/unknown member/);
    expect(await wallet('m')).toEqual({ balance: 100n, held: 0n });
  });

  it.each(['REPEATABLE READ', 'SERIALIZABLE'])('raises under %s', async (level) => {
    await makeMember('m', 1, 100n);
    await withClient(async (client) => {
      await client.query(`BEGIN ISOLATION LEVEL ${level}`);
      try {
        await expect(client.query('SELECT * FROM admit_job($1, $2)', ['m', '10'])).rejects.toThrow(
          /READ COMMITTED/,
        );
      } finally {
        await client.query('ROLLBACK');
      }
    });
    expect(await wallet('m')).toEqual({ balance: 100n, held: 0n });
  });

  it('never exceeds the member cap under parallel admissions', async () => {
    await makeMember('busy', 3, 10_000n);
    const results = await Promise.all(
      Array.from({ length: 12 }, () => store.admitJob('busy', 10n)),
    );
    expect(results.filter((r) => r.status === 'admitted')).toHaveLength(3);
    expect(results.filter((r) => r.status === 'member_cap')).toHaveLength(9);
  });

  it('never exceeds the organisation cap under parallel admissions', async () => {
    await store.createOrg('org', 4);
    const ids = ['a', 'b', 'c', 'd', 'e', 'f'];
    for (const id of ids) {
      await makeMember(id, 5, 1_000n, 'org');
    }
    const results = await Promise.all(
      ids.flatMap((id) => [store.admitJob(id, 10n), store.admitJob(id, 10n)]),
    );
    expect(results.filter((r) => r.status === 'admitted')).toHaveLength(4);
    expect(results.filter((r) => r.status === 'org_cap')).toHaveLength(8);
  });
});

describe('claim_job', () => {
  it('claims jobs first in, first out', async () => {
    await makeMember('m', 5, 1_000n);
    const first = await admit('m', 10n);
    const second = await admit('m', 10n);
    const third = await admit('m', 10n);

    const a = await store.claimJob(5_000, at(0));
    expect(a).toEqual({
      jobId: first,
      memberId: 'm',
      orgId: null,
      holdMicro: 10n,
      attempt: 1,
      maxAttempts: 3,
      leaseUntil: at(5_000),
    });
    expect((await store.claimJob(5_000, at(0)))?.jobId).toBe(second);
    expect((await store.claimJob(5_000, at(0)))?.jobId).toBe(third);
    expect(await store.claimJob(5_000, at(0))).toBeNull();
    expect((await store.getJob(first))?.state).toBe('running');
  });

  it('returns null when nothing is queued', async () => {
    expect(await store.claimJob(1_000, at(0))).toBeNull();
  });

  it('skips rows locked by another connection', async () => {
    await makeMember('m', 5, 1_000n);
    const first = await admit('m', 10n);
    const second = await admit('m', 10n);

    await withClient(async (holder) => {
      await holder.query('BEGIN');
      try {
        const held = await holder.query<{ job_id: bigint }>(
          "SELECT job_id FROM claim_job(interval '60 seconds', $1)",
          [at(0)],
        );
        expect(held.rows[0]?.job_id).toBe(first);
        const other = await store.claimJob(1_000, at(0));
        expect(other?.jobId).toBe(second);
        expect(await store.claimJob(1_000, at(0))).toBeNull();
      } finally {
        await holder.query('ROLLBACK');
      }
    });

    // The holder rolled back, so the first job is claimable again as its first attempt.
    const again = await store.claimJob(1_000, at(0));
    expect(again?.jobId).toBe(first);
    expect(again?.attempt).toBe(1);
  });

  it('never hands one job to two parallel claimers', async () => {
    await makeMember('m', 10, 10_000n);
    for (let i = 0; i < 6; i += 1) {
      await admit('m', 10n);
    }
    const claims = await Promise.all(
      Array.from({ length: 10 }, () => store.claimJob(5_000, at(0))),
    );
    const ids = claims.filter((c) => c !== null).map((c) => c.jobId);
    expect(ids).toHaveLength(6);
    expect(new Set(ids).size).toBe(6);
  });

  it('re-claims an expired lease and increments the attempt', async () => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 10n);
    expect((await store.claimJob(1_000, at(0)))?.attempt).toBe(1);
    expect(await store.claimJob(1_000, at(999))).toBeNull();
    const again = await store.claimJob(1_000, at(1_000));
    expect(again).toMatchObject({ jobId, attempt: 2, leaseUntil: at(2_000) });
  });

  it('skips a job that has used all its attempts', async () => {
    await makeMember('m', 1, 100n);
    await admit('m', 10n, 1);
    expect((await store.claimJob(1_000, at(0)))?.attempt).toBe(1);
    expect(await store.claimJob(1_000, at(5_000))).toBeNull();
  });

  it('rejects a lease that is zero, negative, or non-finite', async () => {
    await expect(store.claimJob(0, at(0))).rejects.toThrow(/lease must be positive/);
    await expect(store.claimJob(-1, at(0))).rejects.toThrow(/lease must be positive/);
    await expect(store.claimJob(Number.POSITIVE_INFINITY, at(0))).rejects.toThrow(/finite/);
    await expect(store.claimJob(Number.NaN, at(0))).rejects.toThrow(/finite/);
  });

  it('rejects a NULL now timestamp', async () => {
    await expect(pool.query("SELECT * FROM claim_job(interval '1 second', NULL)")).rejects.toThrow(
      /now must not be null/,
    );
  });
});

describe('renew_lease', () => {
  it('extends the lease of the current running attempt', async () => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 10n);
    await store.claimJob(1_000, at(0));
    expect(await store.renewLease(jobId, 1, 2_000, at(500))).toEqual({
      status: 'ok',
      leaseUntil: at(2_500),
    });
    expect((await store.getJob(jobId))?.leaseUntil).toEqual(at(2_500));
    // The renewed lease keeps the job from being claimed at the original expiry.
    expect(await store.claimJob(1_000, at(1_500))).toBeNull();
  });

  it('returns stale for the wrong attempt', async () => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 10n);
    await store.claimJob(1_000, at(0));
    expect(await store.renewLease(jobId, 2, 1_000, at(10))).toEqual({ status: 'stale' });
    expect(await store.renewLease(jobId, 0, 1_000, at(10))).toEqual({ status: 'stale' });
    expect((await store.getJob(jobId))?.leaseUntil).toEqual(at(1_000));
  });

  it('returns stale for a queued job', async () => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 10n);
    expect(await store.renewLease(jobId, 0, 1_000, at(0))).toEqual({ status: 'stale' });
    expect(await store.renewLease(jobId, 1, 1_000, at(0))).toEqual({ status: 'stale' });
  });

  it('returns stale for a terminal job', async () => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 10n);
    await store.claimJob(1_000, at(0));
    ok(await store.finishJob(jobId, 1, { succeeded: true }, at(10)));
    expect(await store.renewLease(jobId, 1, 1_000, at(20))).toEqual({ status: 'stale' });
  });

  it('returns stale for a NULL attempt and rejects NULL now or non-finite lease', async () => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 10n);
    await store.claimJob(1_000, at(0));
    const res = await pool.query<{ status: string }>(
      "SELECT status FROM renew_lease($1, NULL, interval '5 seconds', $2)",
      [jobId, at(10)],
    );
    expect(res.rows[0]?.status).toBe('stale');
    expect((await store.getJob(jobId))?.leaseUntil).toEqual(at(1_000));
    await expect(
      pool.query("SELECT * FROM renew_lease($1, 1, interval '5 seconds', NULL)", [jobId]),
    ).rejects.toThrow(/now must not be null/);
    await expect(store.renewLease(jobId, 1, Number.POSITIVE_INFINITY, at(10))).rejects.toThrow(
      /finite/,
    );
  });

  it('returns stale for a missing job and rejects a non-positive lease', async () => {
    expect(await store.renewLease(999n, 1, 1_000, at(0))).toEqual({ status: 'stale' });
    await expect(store.renewLease(999n, 1, 0, at(0))).rejects.toThrow(/lease must be positive/);
  });
});

describe('record_usage', () => {
  it('records NULL charged_micro on a running job', async () => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 10n);
    await store.claimJob(1_000, at(0));
    expect(await store.recordUsage(jobId, 1, 'call-1', 7n)).toBe('recorded');
    expect(await usageRows(jobId)).toEqual([
      { call_id: 'call-1', attempt: 1, cost_micro: 7n, charged_micro: null },
    ]);
  });

  it('records charged_micro = 0 on a terminal job', async () => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 10n);
    await store.claimJob(1_000, at(0));
    ok(await store.finishJob(jobId, 1, { succeeded: true }, at(10)));
    expect(await store.recordUsage(jobId, 1, 'after-finish', 7n)).toBe('recorded');
    expect(await usageRows(jobId)).toEqual([
      { call_id: 'after-finish', attempt: 1, cost_micro: 7n, charged_micro: 0n },
    ]);
  });

  it('is idempotent on an identical repeated call_id and rejects conflicting payload', async () => {
    await makeMember('m', 2, 100n);
    const jobId = await admit('m', 10n);
    const otherJobId = await admit('m', 10n);
    await store.claimJob(1_000, at(0));
    await store.claimJob(1_000, at(0));
    expect(await store.recordUsage(jobId, 1, 'call-1', 7n)).toBe('recorded');
    expect(await store.recordUsage(jobId, 1, 'call-1', 7n)).toBe('duplicate');
    await expect(store.recordUsage(jobId, 1, 'call-1', 99n)).rejects.toThrow(/already recorded/);
    await expect(store.recordUsage(otherJobId, 1, 'call-1', 7n)).rejects.toThrow(
      /already recorded/,
    );
    const rows = await usageRows(jobId);
    expect(rows).toHaveLength(1);
    expect(rows[0]?.cost_micro).toBe(7n);
  });

  it('is idempotent when the same call arrives twice in parallel', async () => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 10n);
    await store.claimJob(1_000, at(0));
    const results = await Promise.all([
      store.recordUsage(jobId, 1, 'same', 5n),
      store.recordUsage(jobId, 1, 'same', 5n),
    ]);
    expect(results.slice().sort()).toEqual(['duplicate', 'recorded']);
    expect(await usageRows(jobId)).toHaveLength(1);
  });

  it('allows a stale attempt but rejects one ahead of the job', async () => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 10n);
    await store.claimJob(1_000, at(0));
    await store.claimJob(1_000, at(2_000));
    expect(await store.recordUsage(jobId, 1, 'old', 3n)).toBe('recorded');
    expect(await store.recordUsage(jobId, 2, 'current', 4n)).toBe('recorded');
    await expect(store.recordUsage(jobId, 3, 'future', 1n)).rejects.toThrow(/ahead of job attempt/);
    expect(await usageRows(jobId)).toHaveLength(2);
  });

  it('rejects bad arguments and an unknown job', async () => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 10n);
    await store.claimJob(1_000, at(0));
    await expect(store.recordUsage(jobId, 0, 'c', 1n)).rejects.toThrow(/attempt must be >= 1/);
    await expect(store.recordUsage(jobId, -1, 'c', 1n)).rejects.toThrow(/attempt must be >= 1/);
    await expect(store.recordUsage(jobId, 1, 'c', -1n)).rejects.toThrow(/cost must be >= 0/);
    await expect(store.recordUsage(jobId, 1, '', 1n)).rejects.toThrow(/call_id must not be empty/);
    await expect(store.recordUsage(424242n, 1, 'c', 1n)).rejects.toThrow(/unknown job/);
    expect(await usageRows(jobId)).toEqual([]);
  });

  it('accepts a zero cost', async () => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 10n);
    await store.claimJob(1_000, at(0));
    expect(await store.recordUsage(jobId, 1, 'free', 0n)).toBe('recorded');
  });
});

describe('finish_job', () => {
  it('charges the winning attempt up to free balance plus hold and absorbs the rest', async () => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 30n);
    await store.claimJob(1_000, at(0));
    await store.recordUsage(jobId, 1, 'old', 40n);
    await store.claimJob(1_000, at(2_000));
    await store.recordUsage(jobId, 2, 'a', 70n);
    await store.recordUsage(jobId, 2, 'b', 50n);

    const result = ok(
      await store.finishJob(jobId, 2, { succeeded: true, result: { x: 1 } }, at(2_500)),
    );
    // Owed 120, available (100 - 30) + 30 = 100, so charge 100 and absorb 160 - 100.
    expect(result).toEqual({ status: 'ok', chargedMicro: 100n, absorbedMicro: 60n });
    expect(await wallet('m')).toEqual({ balance: 0n, held: 0n });
    expect(await chargeEntries(jobId)).toEqual([-100n]);
    expect(await usageRows(jobId)).toEqual([
      { call_id: 'old', attempt: 1, cost_micro: 40n, charged_micro: 0n },
      { call_id: 'a', attempt: 2, cost_micro: 70n, charged_micro: 70n },
      { call_id: 'b', attempt: 2, cost_micro: 50n, charged_micro: 30n },
    ]);
    const job = await store.getJob(jobId);
    expect(job).toMatchObject({
      state: 'succeeded',
      result: { x: 1 },
      failure: null,
      finishedAt: at(2_500),
    });
  });

  it('charges the full amount when it fits', async () => {
    await makeMember('m', 1, 1_000n);
    const jobId = await admit('m', 100n);
    await store.claimJob(1_000, at(0));
    await store.recordUsage(jobId, 1, 'a', 25n);
    await store.recordUsage(jobId, 1, 'b', 35n);
    expect(ok(await store.finishJob(jobId, 1, { succeeded: true }, at(10)))).toEqual({
      status: 'ok',
      chargedMicro: 60n,
      absorbedMicro: 0n,
    });
    expect(await wallet('m')).toEqual({ balance: 940n, held: 0n });
    expect(await ledger('m')).toEqual([
      { kind: 'grant', amount_micro: 1_000n },
      { kind: 'charge', amount_micro: -60n },
    ]);
    expect((await usageRows(jobId)).map((u) => u.charged_micro)).toEqual([25n, 35n]);
  });

  it('can charge beyond the hold from free balance but never beyond free plus hold', async () => {
    await makeMember('m', 2, 100n);
    const jobId = await admit('m', 10n);
    const other = await admit('m', 50n);
    await store.claimJob(1_000, at(0));
    await store.recordUsage(jobId, 1, 'big', 500n);
    // Balance 100, held 60, so free 40 plus this job's 10 gives 50.
    expect(ok(await store.finishJob(jobId, 1, { succeeded: true }, at(10)))).toEqual({
      status: 'ok',
      chargedMicro: 50n,
      absorbedMicro: 450n,
    });
    expect(await wallet('m')).toEqual({ balance: 50n, held: 50n });
    expect((await store.getJob(other))?.state).toBe('queued');
  });

  it('writes no charge entry when nothing is owed', async () => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 40n);
    await store.claimJob(1_000, at(0));
    expect(ok(await store.finishJob(jobId, 1, { succeeded: true }, at(10)))).toEqual({
      status: 'ok',
      chargedMicro: 0n,
      absorbedMicro: 0n,
    });
    expect(await chargeEntries(jobId)).toEqual([]);
    expect(await wallet('m')).toEqual({ balance: 100n, held: 0n });
  });

  it('writes no charge entry when the wallet cannot pay anything', async () => {
    await makeMember('m', 1);
    const jobId = await admit('m', 0n);
    await store.claimJob(1_000, at(0));
    await store.recordUsage(jobId, 1, 'a', 30n);
    expect(ok(await store.finishJob(jobId, 1, { succeeded: true }, at(10)))).toEqual({
      status: 'ok',
      chargedMicro: 0n,
      absorbedMicro: 30n,
    });
    expect(await chargeEntries(jobId)).toEqual([]);
    expect((await usageRows(jobId)).map((u) => u.charged_micro)).toEqual([0n]);
  });

  it('charges nothing on failure, releases the hold and settles all usage to 0', async () => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 40n);
    await store.claimJob(1_000, at(0));
    await store.recordUsage(jobId, 1, 'a', 20n);
    await store.recordUsage(jobId, 1, 'b', 30n);
    expect(
      ok(await store.finishJob(jobId, 1, { succeeded: false, failure: 'boom' }, at(10))),
    ).toEqual({ status: 'ok', chargedMicro: 0n, absorbedMicro: 50n });
    expect(await wallet('m')).toEqual({ balance: 100n, held: 0n });
    expect(await chargeEntries(jobId)).toEqual([]);
    expect((await usageRows(jobId)).map((u) => u.charged_micro)).toEqual([0n, 0n]);
    expect(await store.getJob(jobId)).toMatchObject({
      state: 'failed',
      failure: 'boom',
      result: null,
      finishedAt: at(10),
    });
  });

  it('returns stale for a wrong attempt without side effects', async () => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 40n);
    await store.claimJob(1_000, at(0));
    await store.recordUsage(jobId, 1, 'a', 20n);
    expect(await store.finishJob(jobId, 2, { succeeded: true }, at(10))).toEqual({
      status: 'stale',
    });
    expect(await store.finishJob(jobId, 0, { succeeded: false, failure: 'x' }, at(10))).toEqual({
      status: 'stale',
    });
    expect(await wallet('m')).toEqual({ balance: 100n, held: 40n });
    expect((await store.getJob(jobId))?.state).toBe('running');
    expect((await usageRows(jobId)).map((u) => u.charged_micro)).toEqual([null]);
    expect(await chargeEntries(jobId)).toEqual([]);
  });

  it('returns stale for a late finisher of an older attempt', async () => {
    const { jobId, late } = await lateFinisherScenario();
    expect(late).toEqual({ status: 'stale' });
    const job = await store.getJob(jobId);
    expect(job).toMatchObject({ state: 'running', attempt: 2 });
    expect(await wallet('late')).toEqual({ balance: 1_000n, held: 100n });
  });

  it('returns stale for a job that already ended and changes nothing', async () => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 40n);
    await store.claimJob(1_000, at(0));
    await store.recordUsage(jobId, 1, 'a', 20n);
    ok(await store.finishJob(jobId, 1, { succeeded: true }, at(10)));
    const before = await wallet('m');
    expect(await store.finishJob(jobId, 1, { succeeded: true }, at(20))).toEqual({
      status: 'stale',
    });
    expect(await store.finishJob(jobId, 1, { succeeded: false, failure: 'x' }, at(20))).toEqual({
      status: 'stale',
    });
    expect(await wallet('m')).toEqual(before);
    expect(await chargeEntries(jobId)).toEqual([-20n]);
    expect(await store.getJob(jobId)).toMatchObject({ state: 'succeeded', finishedAt: at(10) });
  });

  it('returns stale for a queued job and for a missing job', async () => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 40n);
    expect(await store.finishJob(jobId, 0, { succeeded: true }, at(0))).toEqual({
      status: 'stale',
    });
    expect(await store.finishJob(jobId, 1, { succeeded: true }, at(0))).toEqual({
      status: 'stale',
    });
    expect(await store.finishJob(31337n, 1, { succeeded: true }, at(0))).toEqual({
      status: 'stale',
    });
    expect(await wallet('m')).toEqual({ balance: 100n, held: 40n });
    expect((await store.getJob(jobId))?.state).toBe('queued');
  });

  it('ends exactly once when finish_job is delivered twice in parallel', async () => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 40n);
    await store.claimJob(1_000, at(0));
    await store.recordUsage(jobId, 1, 'a', 20n);
    const results = await Promise.all([
      store.finishJob(jobId, 1, { succeeded: true }, at(10)),
      store.finishJob(jobId, 1, { succeeded: true }, at(10)),
    ]);
    expect(results.map((r) => r.status).sort()).toEqual(['ok', 'stale']);
    expect(await chargeEntries(jobId)).toEqual([-20n]);
    expect(await wallet('m')).toEqual({ balance: 80n, held: 0n });
  });

  it('returns stale for a NULL attempt and preserves falsy JSON results', async () => {
    await makeMember('m', 3, 1_000n);
    const j1 = await admit('m', 10n);
    const j2 = await admit('m', 10n);
    const j3 = await admit('m', 10n);
    await store.claimJob(1_000, at(0));
    await store.claimJob(1_000, at(0));
    await store.claimJob(1_000, at(0));
    await store.recordUsage(j1, 1, 'falsy-1', 5n);

    const staleNull = await pool.query<{ status: string }>(
      'SELECT status FROM finish_job($1, NULL, true, NULL, NULL, $2)',
      [j1, at(10)],
    );
    expect(staleNull.rows[0]?.status).toBe('stale');
    expect((await store.getJob(j1))?.state).toBe('running');

    ok(await store.finishJob(j1, 1, { succeeded: true, result: false }, at(10)));
    ok(await store.finishJob(j2, 1, { succeeded: true, result: 0 }, at(10)));
    ok(await store.finishJob(j3, 1, { succeeded: true, result: '' }, at(10)));
    expect((await store.getJob(j1))?.result).toBe(false);
    expect((await store.getJob(j2))?.result).toBe(0);
    expect((await store.getJob(j3))?.result).toBe('');
  });

  it('allocates partial charges in order across zero-cost and positive-cost rows', async () => {
    await makeMember('m', 1, 50n);
    const jobId = await admit('m', 50n);
    await store.claimJob(1_000, at(0));
    await store.recordUsage(jobId, 1, 'u1', 0n);
    await store.recordUsage(jobId, 1, 'u2', 30n);
    await store.recordUsage(jobId, 1, 'u3', 0n);
    await store.recordUsage(jobId, 1, 'u4', 30n);
    await store.recordUsage(jobId, 1, 'u5', 10n);
    expect(ok(await store.finishJob(jobId, 1, { succeeded: true }, at(10)))).toEqual({
      status: 'ok',
      chargedMicro: 50n,
      absorbedMicro: 20n,
    });
    expect((await usageRows(jobId)).map((u) => u.charged_micro)).toEqual([0n, 30n, 0n, 20n, 0n]);
  });

  it.each(['REPEATABLE READ', 'SERIALIZABLE'])('raises under %s', async (level) => {
    await makeMember('m', 1, 100n);
    const jobId = await admit('m', 10n);
    await store.claimJob(1_000, at(0));
    await withClient(async (client) => {
      await client.query(`BEGIN ISOLATION LEVEL ${level}`);
      try {
        await expect(
          client.query('SELECT * FROM finish_job($1, 1, true, NULL, NULL, $2)', [jobId, at(10)]),
        ).rejects.toThrow(/READ COMMITTED/);
      } finally {
        await client.query('ROLLBACK');
      }
    });
  });

  it('blocks until an uncommitted record_usage commits and settles that row', async () => {
    await makeMember('m', 1, 1_000n);
    const jobId = await admit('m', 100n);
    await store.claimJob(1_000, at(0));

    await withClient(async (usageClient) => {
      await usageClient.query('BEGIN ISOLATION LEVEL READ COMMITTED');
      try {
        await usageClient.query('SELECT record_usage($1, 1, $2, $3)', [jobId, 'in-flight', 45n]);
        let finishResolved = false;
        const finishPromise = store.finishJob(jobId, 1, { succeeded: true }, at(10)).then((res) => {
          finishResolved = true;
          return res;
        });
        await new Promise((resolve) => setTimeout(resolve, 40));
        expect(finishResolved).toBe(false);
        await usageClient.query('COMMIT');
        const finished = ok(await finishPromise);
        expect(finished).toEqual({ status: 'ok', chargedMicro: 45n, absorbedMicro: 0n });
      } catch (error) {
        await usageClient.query('ROLLBACK').catch(() => undefined);
        throw error;
      }
    });
  });

  it('settles usage recorded while the job finishes', async () => {
    await makeMember('m', 1, 10_000n);
    const jobId = await admit('m', 1_000n);
    await store.claimJob(1_000, at(0));
    await Promise.all([
      store.finishJob(jobId, 1, { succeeded: true }, at(10)),
      ...Array.from({ length: 5 }, (_, i) => store.recordUsage(jobId, 1, `c${i}`, 10n)),
    ]);
    // Whatever order they ran in, every row is settled and the invariants hold (afterEach).
    const rows = await usageRows(jobId);
    expect(rows.every((r) => r.charged_micro !== null)).toBe(true);
  });
});

describe('sweep_job', () => {
  it('fails one expired out-of-attempts job per call', async () => {
    await makeMember('m', 3, 1_000n);
    const first = await admit('m', 100n, 1);
    const second = await admit('m', 100n, 1);
    await store.claimJob(1_000, at(0));
    await store.claimJob(1_000, at(100));

    expect(await store.sweepJob(at(5_000))).toBe(first);
    expect((await store.getJob(second))?.state).toBe('running');
    expect(await wallet('m')).toEqual({ balance: 1_000n, held: 100n });
    expect(await store.sweepJob(at(5_000))).toBe(second);
    expect(await store.sweepJob(at(5_000))).toBeNull();
    expect(await wallet('m')).toEqual({ balance: 1_000n, held: 0n });
  });

  it('releases the hold, settles usage to 0 and records the failure', async () => {
    await makeMember('m', 1, 500n);
    const jobId = await admit('m', 200n, 1);
    await store.claimJob(1_000, at(0));
    await store.recordUsage(jobId, 1, 'a', 30n);
    await store.recordUsage(jobId, 1, 'b', 40n);
    expect(await wallet('m')).toEqual({ balance: 500n, held: 200n });

    expect(await store.sweepJob(at(1_000))).toBe(jobId);
    expect(await wallet('m')).toEqual({ balance: 500n, held: 0n });
    expect((await usageRows(jobId)).map((u) => u.charged_micro)).toEqual([0n, 0n]);
    expect(await chargeEntries(jobId)).toEqual([]);
    expect(await store.getJob(jobId)).toMatchObject({
      state: 'failed',
      failure: 'lease_expired',
      finishedAt: at(1_000),
    });
    // Once swept the job is terminal; a late finisher is stale.
    expect(await store.finishJob(jobId, 1, { succeeded: true }, at(1_001))).toEqual({
      status: 'stale',
    });
  });

  it('ignores jobs with attempts left, unexpired leases and queued jobs', async () => {
    await makeMember('m', 5, 1_000n);
    const retryable = await admit('m', 10n, 2);
    const live = await admit('m', 10n, 1);
    await admit('m', 10n, 1);
    await store.claimJob(1_000, at(0)); // retryable, attempt 1 of 2
    await store.claimJob(10_000, at(0)); // live, attempt 1 of 1, lease until 10s
    expect(await store.sweepJob(at(5_000))).toBeNull();
    expect((await store.getJob(retryable))?.state).toBe('running');
    expect((await store.getJob(live))?.state).toBe('running');
  });

  it('returns null when there is nothing to sweep', async () => {
    expect(await store.sweepJob(at(0))).toBeNull();
  });

  it.each(['REPEATABLE READ', 'SERIALIZABLE'])('raises under %s', async (level) => {
    await withClient(async (client) => {
      await client.query(`BEGIN ISOLATION LEVEL ${level}`);
      try {
        await expect(client.query('SELECT sweep_job($1)', [at(0)])).rejects.toThrow(
          /READ COMMITTED/,
        );
      } finally {
        await client.query('ROLLBACK');
      }
    });
  });

  it('rejects NULL now', async () => {
    await expect(pool.query('SELECT sweep_job(NULL)')).rejects.toThrow(/now must not be null/);
  });

  it('ends exactly once when it races a finishing worker', async () => {
    await makeMember('m', 1, 500n);
    const jobId = await admit('m', 200n, 1);
    await store.claimJob(1_000, at(0));
    await store.recordUsage(jobId, 1, 'a', 30n);
    const [swept, finished] = await Promise.all([
      store.sweepJob(at(1_000)),
      store.finishJob(jobId, 1, { succeeded: true }, at(1_000)),
    ]);
    // Exactly one of the two ended the job; the invariants (afterEach) prove the hold left once.
    expect((swept === jobId ? 1 : 0) + (finished.status === 'ok' ? 1 : 0)).toBe(1);
    expect((await wallet('m')).held).toBe(0n);
  });
});

describe('checkInvariants', () => {
  it('returns no violations for an empty database', async () => {
    expect(await store.checkInvariants(SQL_DIR)).toEqual([]);
  });

  it('reports violations when the data is corrupted directly', async () => {
    skipInvariantCheck = true;
    await makeMember('m', 1, 100n);
    await pool.query('UPDATE wallet SET balance_micro = 150 WHERE member_id = $1', ['m']);
    await pool.query('UPDATE wallet SET held_micro = 10 WHERE member_id = $1', ['m']);
    const names = (await store.checkInvariants(SQL_DIR)).map((v) => v.invariant);
    expect(names).toContain('wallet_balance_ledger_mismatch');
    expect(names).toContain('wallet_held_jobs_mismatch');
    await resetDatabase();
    expect(await store.checkInvariants(SQL_DIR)).toEqual([]);
  });

  it('reports a violation when a broken variant removes a guard', async () => {
    skipInvariantCheck = true;
    try {
      await applySqlFile(pool, path.join(SQL_DIR, 'broken', 'finish_no_attempt_check.sql'));
      const { jobId, late } = await lateFinisherScenario();
      expect(late.status).toBe('ok');
      const violations = await store.checkInvariants(SQL_DIR);
      expect(violations.map((v) => v.invariant)).toContain('usage_charged_on_non_winning_attempt');
      expect(violations.some((v) => v.detail.includes(`job_id=${jobId}`))).toBe(true);
    } finally {
      await applySqlFile(pool, path.join(SQL_DIR, 'functions.sql'));
      await resetDatabase();
    }
    expect(await store.checkInvariants(SQL_DIR)).toEqual([]);
  });
});

describe('broken variants', () => {
  it.each(BROKEN_FILES)(
    '%s installs cleanly and functions.sql restores behaviour',
    async (file) => {
      const countFunctions = async (): Promise<number> => {
        const result = await pool.query<{ n: string }>(
          `SELECT count(*)::text AS n
           FROM pg_proc
           WHERE pronamespace = 'public'::regnamespace
             AND proname IN (
               'grant_credit', 'admit_job', 'claim_job', 'renew_lease',
               'record_usage', 'finish_job', 'sweep_job'
             )`,
        );
        return Number(result.rows[0]?.n);
      };
      expect(await countFunctions()).toBe(7);
      try {
        await applySqlFile(pool, path.join(SQL_DIR, 'broken', file));
        // Same signature, so the function was replaced and not overloaded.
        expect(await countFunctions()).toBe(7);
      } finally {
        await applySqlFile(pool, path.join(SQL_DIR, 'functions.sql'));
      }
      expect(await countFunctions()).toBe(7);
      const { late } = await lateFinisherScenario();
      expect(late).toEqual({ status: 'stale' });
    },
  );

  it('every broken file holds exactly one function definition', async () => {
    const { readFile } = await import('node:fs/promises');
    for (const file of BROKEN_FILES) {
      const text = await readFile(path.join(SQL_DIR, 'broken', file), 'utf8');
      expect(text.match(/CREATE OR REPLACE FUNCTION/g)).toHaveLength(1);
    }
  });
});
