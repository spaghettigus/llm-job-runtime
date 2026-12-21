/** Money is a whole number of millionths of a dollar, always a `bigint`. */
export type Micro = bigint;

export type JobState = 'queued' | 'running' | 'succeeded' | 'failed';

export type AdmitResult =
  | { status: 'admitted'; jobId: bigint }
  | { status: 'member_cap' | 'org_cap' | 'insufficient_balance' };

export interface ClaimedJob {
  jobId: bigint;
  memberId: string;
  orgId: string | null;
  holdMicro: bigint;
  /** The attempt number is the fencing token for every later write. */
  attempt: number;
  maxAttempts: number;
  leaseUntil: Date;
}

export type RenewResult = { status: 'ok'; leaseUntil: Date } | { status: 'stale' };

export type FinishInput =
  { succeeded: true; result?: unknown } | { succeeded: false; failure: string };

export type FinishResult =
  { status: 'ok'; chargedMicro: bigint; absorbedMicro: bigint } | { status: 'stale' };

export interface InvariantViolation {
  invariant: string;
  detail: string;
}

export interface WalletSnapshot {
  memberId: string;
  balanceMicro: bigint;
  heldMicro: bigint;
}

export interface JobRow {
  id: bigint;
  memberId: string;
  orgId: string | null;
  state: JobState;
  holdMicro: bigint;
  attempt: number;
  maxAttempts: number;
  leaseUntil: Date | null;
  result: unknown;
  failure: string | null;
  createdAt: Date;
  updatedAt: Date;
  finishedAt: Date | null;
}
