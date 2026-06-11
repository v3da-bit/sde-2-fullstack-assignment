import { redis } from '../config/redis';
import { pool } from '../config/db';
import type { RowDataPacket } from 'mysql2';

export interface Mailbox {
  id: number;
  user_id: number;
  email: string;
  daily_limit: number;
  hourly_limit: number;
}

export type LimitReason = 'daily' | 'hourly';
export type CheckResult =
  | { allowed: true }
  | { allowed: false; reason: LimitReason };

function dayKey(mailboxId: number, now = new Date()): string {
  const y = now.getUTCFullYear();
  const m = String(now.getUTCMonth() + 1).padStart(2, '0');
  const d = String(now.getUTCDate()).padStart(2, '0');
  return `rl:daily:${mailboxId}:${y}-${m}-${d}`;
}

function hourKey(mailboxId: number, now = new Date()): string {
  const y = now.getUTCFullYear();
  const m = String(now.getUTCMonth() + 1).padStart(2, '0');
  const d = String(now.getUTCDate()).padStart(2, '0');
  const h = String(now.getUTCHours()).padStart(2, '0');
  return `rl:hourly:${mailboxId}:${y}-${m}-${d}T${h}`;
}

export async function getMailbox(mailboxId: number): Promise<Mailbox | null> {
  const [rows] = await pool.execute<RowDataPacket[]>(
    'SELECT id, user_id, email, daily_limit, hourly_limit FROM mailboxes WHERE id = ?',
    [mailboxId],
  );
  return (rows[0] as Mailbox) ?? null;
}

/**
 * Check whether the mailbox can send another email right now, and if so,
 * increment the counter. Returns { allowed: false } when a limit would be
 * crossed.
 */
export async function checkAndIncrement(mailboxId: number): Promise<CheckResult> {
  const mailbox = await getMailbox(mailboxId);
  if (!mailbox) return { allowed: false, reason: 'daily' };

  const dKey = dayKey(mailboxId);
  const hKey = hourKey(mailboxId);

  const rateLimitScript = `
    local dailyKey = KEYS[1]
    local hourlyKey = KEYS[2]
    local dailyLimit = tonumber(ARGV[1])
    local hourlyLimit = tonumber(ARGV[2])

    local dailyCount = tonumber(redis.call('get', dailyKey) or '0')
    local hourlyCount = tonumber(redis.call('get', hourlyKey) or '0')

    if dailyCount >= dailyLimit then
      return 'daily'
    end
    if hourlyCount >= hourlyLimit then
      return 'hourly'
    end

    local newDaily = redis.call('incr', dailyKey)
    if newDaily == 1 then
      redis.call('expire', dailyKey, 86400)
    end

    local newHourly = redis.call('incr', hourlyKey)
    if newHourly == 1 then
      redis.call('expire', hourlyKey, 3600)
    end

    return 'allowed'
  `;

  const result = await redis.eval(
    rateLimitScript,
    2,
    dKey,
    hKey,
    mailbox.daily_limit,
    mailbox.hourly_limit
  ) as string;

  if (result === 'allowed') {
    return { allowed: true };
  } else {
    return { allowed: false, reason: result as LimitReason };
  }
}

export interface QuotaSnapshot {
  mailboxId: number;
  email: string;
  daily: { used: number; limit: number };
  hourly: { used: number; limit: number };
}

export async function readQuota(mailboxId: number): Promise<QuotaSnapshot | null> {
  const mailbox = await getMailbox(mailboxId);
  if (!mailbox) return null;

  const dKey = dayKey(mailboxId);
  const hKey = hourKey(mailboxId);

  const dailyRaw = await redis.get(dKey);
  const hourlyRaw = await redis.get(hKey);

  return {
    mailboxId,
    email: mailbox.email,
    daily: { used: parseInt(dailyRaw ?? '0', 10), limit: mailbox.daily_limit },
    hourly: { used: parseInt(hourlyRaw ?? '0', 10), limit: mailbox.hourly_limit },
  };
}

/**
 * Approximate remaining budget for a mailbox in a given window. Used by the
 * resume code path to decide how many sends to schedule "today".
 */
export async function remainingBudget(mailboxId: number): Promise<{
  daily: number;
  hourly: number;
} | null> {
  const snapshot = await readQuota(mailboxId);
  if (!snapshot) return null;
  return {
    daily: Math.max(0, snapshot.daily.limit - snapshot.daily.used),
    hourly: Math.max(0, snapshot.hourly.limit - snapshot.hourly.used),
  };
}
