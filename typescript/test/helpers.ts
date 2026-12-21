import type { Pool } from 'pg';

export function requireDatabaseUrl(): string {
  const url = process.env['DATABASE_URL'];
  if (url === undefined || url === '') {
    throw new Error('DATABASE_URL is required; run via scripts/with-pg.sh or set it explicitly');
  }
  return url;
}

export async function resetDatabase(pool: Pool): Promise<void> {
  await pool.query(
    'TRUNCATE ledger_entry, usage, job, wallet, member, org RESTART IDENTITY CASCADE',
  );
}
