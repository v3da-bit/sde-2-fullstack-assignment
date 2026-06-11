import type { Job } from 'bullmq';
import { pool } from '../config/db';
import { checkAndIncrement } from '../mailboxes/rateLimiter';
import { send } from './smtpAdapter';
import type { RowDataPacket } from 'mysql2';

interface SendJob {
  scheduledEmailId: number;
}

interface JoinedRow extends RowDataPacket {
  id: number;
  sequence_id: number;
  step_id: number;
  prospect_id: number;
  mailbox_id: number;
  status: string;
  attempts: number;
  subject: string;
  body: string;
  prospect_email: string;
  prospect_status: string;
  mailbox_email: string;
  sequence_status: string;
}

export async function processSendJob(job: Job<SendJob>): Promise<void> {
  const { scheduledEmailId } = job.data;

  const [rows] = await pool.execute<JoinedRow[]>(
    `SELECT se.id, se.sequence_id, se.step_id, se.prospect_id, se.mailbox_id,
            se.status, se.attempts,
            st.subject, st.body,
            p.email AS prospect_email, p.status AS prospect_status,
            m.email AS mailbox_email,
            s.status AS sequence_status
       FROM scheduled_emails se
       JOIN sequence_steps st ON st.id = se.step_id
       JOIN prospects p ON p.id = se.prospect_id
       JOIN mailboxes m ON m.id = se.mailbox_id
       JOIN sequences s ON s.id = se.sequence_id
      WHERE se.id = ?
      LIMIT 1`,
    [scheduledEmailId],
  );
  const row = rows[0];
  if (!row) {
    console.warn(`[worker] scheduled_email ${scheduledEmailId} not found`);
    return;
  }
  if (row.status !== 'pending') {
    return;
  }
  if (row.sequence_status === 'paused') {
    console.log(`[worker] sequence ${row.sequence_id} is paused; skipping execution for scheduled_email ${row.id} (status remains pending)`);
    return;
  }
  if (row.prospect_status !== 'active') {
    await pool.execute(
      "UPDATE scheduled_emails SET status='skipped' WHERE id=?",
      [row.id],
    );
    await pool.execute(
      'INSERT INTO send_logs (scheduled_email_id, mailbox_id, status, message) VALUES (?, ?, ?, ?)',
      [row.id, row.mailbox_id, 'skipped', `prospect ${row.prospect_status}`],
    );
    return;
  }

  await pool.execute(
    "UPDATE scheduled_emails SET status='processing', attempts = attempts + 1 WHERE id = ?",
    [row.id],
  );

  const check = await checkAndIncrement(row.mailbox_id);
  if (!check.allowed) {
    const now = new Date();
    let newScheduledAt: Date;
    if (check.reason === 'hourly') {
      newScheduledAt = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate(), now.getUTCHours() + 1, 0, 0, 0));
    } else {
      newScheduledAt = new Date(Date.UTC(now.getUTCFullYear(), now.getUTCMonth(), now.getUTCDate() + 1, 0, 0, 0, 0));
    }

    await pool.execute(
      "UPDATE scheduled_emails SET status='pending', scheduled_at=? WHERE id = ?",
      [newScheduledAt, row.id],
    );
    await pool.execute(
      'INSERT INTO send_logs (scheduled_email_id, mailbox_id, status, message) VALUES (?, ?, ?, ?)',
      [row.id, row.mailbox_id, 'rate_limited', `limit hit: ${check.reason}, rescheduled for ${newScheduledAt.toISOString()}`],
    );

    // Re-enqueue a delayed job in BullMQ
    const delay = Math.max(0, newScheduledAt.getTime() - Date.now());
    await (job as any).queue.add(
      'send',
      { scheduledEmailId: row.id, sequenceId: row.sequence_id },
      { delay, jobId: `se-${row.id}-resched-${Date.now()}` }
    );
    return;
  }

  try {
    await send({
      from: row.mailbox_email,
      to: row.prospect_email,
      subject: row.subject,
      body: row.body,
    });
    await pool.execute(
      "UPDATE scheduled_emails SET status='sent', sent_at=NOW() WHERE id = ?",
      [row.id],
    );
    await pool.execute(
      'INSERT INTO send_logs (scheduled_email_id, mailbox_id, status, message) VALUES (?, ?, ?, ?)',
      [row.id, row.mailbox_id, 'sent', 'Email dispatched'],
    );
  } catch (err) {
    const message = (err as Error).message;
    await pool.execute(
      "UPDATE scheduled_emails SET status='failed', last_error=? WHERE id = ?",
      [message, row.id],
    );
    throw err;
  }
}
