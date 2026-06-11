import { pool } from '../config/db';
import { Queue } from 'bullmq';
import { bullConnection } from '../config/redis';
import { getSteps, getProspects, setSequenceStatus, type Step } from './service';
import type { RowDataPacket, ResultSetHeader } from 'mysql2';
import { redis } from '../config/redis';
import { getMailbox, type Mailbox } from '../mailboxes/rateLimiter';

export const SEND_QUEUE = 'email-send';
export const sendQueue = new Queue(SEND_QUEUE, { connection: bullConnection });

interface ScheduleOpts {
  sequenceId: number;
  /** When to start scheduling from. Defaults to now. */
  from?: Date;
}

interface ScheduleResult {
  scheduled: number;
  skipped: number;
}

/**
 * Schedule a sequence: for each (prospect, step) pair, create a
 * `scheduled_emails` row and enqueue a delayed BullMQ job.
 */
export async function scheduleSequence(opts: ScheduleOpts): Promise<ScheduleResult> {
  const { sequenceId, from = new Date() } = opts;

  const steps = await getSteps(sequenceId);
  const prospects = await getProspects(sequenceId);
  const mailboxId = await pickMailboxForSequence(sequenceId);

  let scheduled = 0;
  let skipped = 0;

  for (const prospect of prospects) {
    if (prospect.status !== 'active') {
      skipped++;
      continue;
    }

    // Walk every step for this prospect.
    for (let i = 0; i < steps.length; i++) {
      try {
        const step = steps[i];
        const delayMs = step.delay_days * 24 * 60 * 60 * 1000;
        const scheduledAt = new Date(from.getTime() + delayMs);

        const [result] = await pool.execute<ResultSetHeader>(
          `INSERT INTO scheduled_emails
             (sequence_id, step_id, prospect_id, mailbox_id, scheduled_at, status, attempts)
           VALUES (?, ?, ?, ?, ?, 'pending', 0)`,
          [sequenceId, step.id, prospect.id, mailboxId, scheduledAt],
        );

        const delay = Math.max(0, scheduledAt.getTime() - Date.now());
        await sendQueue.add(
          'send',
          { scheduledEmailId: result.insertId, sequenceId },
          { delay, jobId: `se-${result.insertId}` },
        );
        scheduled++;
      } catch (err) {
        console.error(
          `[scheduler] step skipped for prospect ${prospect.id} at index ${i}:`,
          (err as Error).message,
        );
        skipped++;
      }
    }
  }

  await setSequenceStatus(sequenceId, 'active');
  return { scheduled, skipped };
}

function dayKeyStr(mailboxId: number, date: Date): string {
  const y = date.getUTCFullYear();
  const m = String(date.getUTCMonth() + 1).padStart(2, '0');
  const d = String(date.getUTCDate()).padStart(2, '0');
  return `rl:daily:${mailboxId}:${y}-${m}-${d}`;
}

function hourKeyStr(mailboxId: number, date: Date): string {
  const y = date.getUTCFullYear();
  const m = String(date.getUTCMonth() + 1).padStart(2, '0');
  const d = String(date.getUTCDate()).padStart(2, '0');
  const h = String(date.getUTCHours()).padStart(2, '0');
  return `rl:hourly:${mailboxId}:${y}-${m}-${d}T${h}`;
}

interface MailboxTracker {
  mailbox: Mailbox;
  dailyCounts: Map<string, number>;
  hourlyCounts: Map<string, number>;
}

async function initMailboxTracker(mailboxId: number, excludeSequenceId: number): Promise<MailboxTracker> {
  const mailbox = await getMailbox(mailboxId);
  if (!mailbox) {
    throw new Error(`Mailbox ${mailboxId} not found`);
  }

  const dailyCounts = new Map<string, number>();
  const hourlyCounts = new Map<string, number>();

  const now = new Date();
  const dKeyCurrent = dayKeyStr(mailboxId, now);
  const hKeyCurrent = hourKeyStr(mailboxId, now);

  const dailyRaw = await redis.get(dKeyCurrent);
  const hourlyRaw = await redis.get(hKeyCurrent);

  dailyCounts.set(dKeyCurrent, parseInt(dailyRaw ?? '0', 10));
  hourlyCounts.set(hKeyCurrent, parseInt(hourlyRaw ?? '0', 10));

  // Query MySQL for existing pending scheduled emails, excluding the sequence we are resuming
  const [rows] = await pool.execute<RowDataPacket[]>(
    `SELECT scheduled_at FROM scheduled_emails WHERE mailbox_id = ? AND status = 'pending' AND sequence_id != ?`,
    [mailboxId, excludeSequenceId]
  );

  for (const row of rows) {
    const scheduledAt = new Date(row.scheduled_at);
    const dKey = dayKeyStr(mailboxId, scheduledAt);
    const hKey = hourKeyStr(mailboxId, scheduledAt);

    dailyCounts.set(dKey, (dailyCounts.get(dKey) ?? 0) + 1);
    hourlyCounts.set(hKey, (hourlyCounts.get(hKey) ?? 0) + 1);
  }

  return { mailbox, dailyCounts, hourlyCounts };
}

function findNextAvailableSlot(tracker: MailboxTracker, startTime: Date): Date {
  const { mailbox, dailyCounts, hourlyCounts } = tracker;
  let candidate = new Date(Math.max(startTime.getTime(), Date.now()));

  while (true) {
    const dKey = dayKeyStr(mailbox.id, candidate);
    const hKey = hourKeyStr(mailbox.id, candidate);

    const dayCount = dailyCounts.get(dKey) ?? 0;
    const hourCount = hourlyCounts.get(hKey) ?? 0;

    if (dayCount >= mailbox.daily_limit) {
      candidate = new Date(Date.UTC(
        candidate.getUTCFullYear(),
        candidate.getUTCMonth(),
        candidate.getUTCDate() + 1,
        0, 0, 0, 0
      ));
      continue;
    }

    if (hourCount >= mailbox.hourly_limit) {
      candidate = new Date(Date.UTC(
        candidate.getUTCFullYear(),
        candidate.getUTCMonth(),
        candidate.getUTCDate(),
        candidate.getUTCHours() + 1,
        0, 0, 0
      ));
      continue;
    }

    dailyCounts.set(dKey, dayCount + 1);
    hourlyCounts.set(hKey, hourCount + 1);
    return candidate;
  }
}

/**
 * Resume a paused sequence: pick remaining pending emails and re-enqueue
 * them spaced by the configured step delays from "now".
 */
export async function resumeSequence(sequenceId: number): Promise<ScheduleResult> {
  const [pendingEmails] = await pool.execute<RowDataPacket[]>(
    `SELECT se.id, se.step_id, se.prospect_id, se.mailbox_id, ss.delay_days, ss.step_order
       FROM scheduled_emails se
       JOIN sequence_steps ss ON se.step_id = ss.id
      WHERE se.sequence_id = ? AND se.status = 'pending'
      ORDER BY se.prospect_id ASC, ss.step_order ASC`,
    [sequenceId]
  );

  if (pendingEmails.length === 0) {
    return { scheduled: 0, skipped: 0 };
  }

  const mailboxIds = Array.from(new Set(pendingEmails.map(pe => pe.mailbox_id)));
  const trackers = new Map<number, MailboxTracker>();
  for (const mId of mailboxIds) {
    trackers.set(mId, await initMailboxTracker(mId, sequenceId));
  }

  const prospectGroups = new Map<number, typeof pendingEmails>();
  for (const pe of pendingEmails) {
    let group = prospectGroups.get(pe.prospect_id);
    if (!group) {
      group = [];
      prospectGroups.set(pe.prospect_id, group);
    }
    group.push(pe);
  }

  let scheduled = 0;
  let skipped = 0;
  const now = new Date();

  for (const [prospectId, emails] of prospectGroups) {
    let prevStepActualTime: Date | null = null;
    let prevStepDelayDays = 0;

    for (const pe of emails) {
      const tracker = trackers.get(pe.mailbox_id);
      if (!tracker) {
        skipped++;
        continue;
      }

      let targetTime: Date;
      if (prevStepActualTime === null) {
        targetTime = new Date(now.getTime() + pe.delay_days * 24 * 60 * 60 * 1000);
      } else {
        const relativeDelayMs = Math.max(0, pe.delay_days - prevStepDelayDays) * 24 * 60 * 60 * 1000;
        targetTime = new Date(prevStepActualTime.getTime() + relativeDelayMs);
      }

      try {
        const actualTime = findNextAvailableSlot(tracker, targetTime);

        await pool.execute(
          "UPDATE scheduled_emails SET scheduled_at = ? WHERE id = ?",
          [actualTime, pe.id]
        );

        const delay = Math.max(0, actualTime.getTime() - Date.now());
        await sendQueue.add(
          'send',
          { scheduledEmailId: pe.id, sequenceId },
          { delay, jobId: `se-${pe.id}` }
        );

        prevStepActualTime = actualTime;
        prevStepDelayDays = pe.delay_days;
        scheduled++;
      } catch (err) {
        console.error(
          `[scheduler] Failed to resume email ${pe.id} for prospect ${prospectId}:`,
          (err as Error).message
        );
        skipped++;
      }
    }
  }

  return { scheduled, skipped };
}

async function pickMailboxForSequence(sequenceId: number): Promise<number> {
  const [rows] = await pool.execute<RowDataPacket[]>(
    `SELECT m.id
       FROM sequences s
       JOIN mailboxes m ON m.user_id = s.user_id
      WHERE s.id = ?
      ORDER BY m.id ASC
      LIMIT 1`,
    [sequenceId],
  );
  if (rows.length === 0) {
    throw new Error('no mailbox available for sequence');
  }
  return rows[0].id as number;
}

export async function cancelDelayedJobs(sequenceId: number): Promise<number> {
  const jobs = await sendQueue.getDelayed(0, 5000);
  let cancelled = 0;
  for (const job of jobs) {
    if (job.data?.sequenceId === sequenceId) {
      await job.remove();
      cancelled++;
    }
  }
  return cancelled;
}

export function _typeBrand(): Step | undefined {
  return undefined;
}
