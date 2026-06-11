import { describe, it, expect, afterEach, vi, beforeEach } from 'vitest';
import { redis } from '../config/redis';
import { pool } from '../config/db';
import { resumeSequence, sendQueue } from '../sequences/scheduler';

vi.mock('../config/db', () => ({
  pool: {
    execute: vi.fn(),
  },
}));

vi.mock('bullmq', () => {
  const mockQueueInstance = {
    add: vi.fn(),
    close: vi.fn(),
    getDelayed: vi.fn().mockResolvedValue([]),
  };
  return {
    Queue: vi.fn().mockImplementation(() => mockQueueInstance),
  };
});

describe('Resume Sequence Scheduler Tests', () => {
  afterEach(async () => {
    vi.clearAllMocks();
    const keys = await redis.keys('rl:*');
    const testKeys = keys.filter(k => k.includes(':999:'));
    if (testKeys.length > 0) {
      await redis.del(...testKeys);
    }
  });

  it('should schedule emails cascading relative to actual scheduled times and respect mailbox daily limits', async () => {
    // Mailbox 999: limit of 1 email per day (daily_limit: 1)
    vi.mocked(pool.execute).mockImplementation(async (sql: any, params?: any) => {
      const queryStr = typeof sql === 'string' ? sql : (sql?.sql || '');
      // 1. SELECT pending scheduled_emails
      if (queryStr.includes('SELECT se.id, se.step_id, se.prospect_id, se.mailbox_id')) {
        return [[
          { id: 101, step_id: 1, prospect_id: 1, mailbox_id: 999, delay_days: 1, step_order: 1 },
          { id: 102, step_id: 2, prospect_id: 1, mailbox_id: 999, delay_days: 3, step_order: 2 },
          { id: 103, step_id: 1, prospect_id: 2, mailbox_id: 999, delay_days: 1, step_order: 1 },
        ], []] as any;
      }
      // 2. getMailbox SELECT
      if (queryStr.includes('SELECT id, user_id, email, daily_limit, hourly_limit FROM mailboxes')) {
        return [[{ id: 999, user_id: 1, email: 'test@example.com', daily_limit: 1, hourly_limit: 10 }], []] as any;
      }
      // 3. SELECT existing pending scheduled emails (exclude current sequence)
      if (queryStr.includes('SELECT scheduled_at FROM scheduled_emails WHERE mailbox_id = ? AND status = ?')) {
        return [[], []] as any; // No other emails pending
      }
      // 4. UPDATE scheduled_emails
      if (queryStr.includes('UPDATE scheduled_emails SET scheduled_at = ? WHERE id = ?')) {
        return [[{ affectedRows: 1 }], []] as any;
      }
      return [[], []];
    });

    const result = await resumeSequence(1);
    expect(result.scheduled).toBe(3);
    expect(result.skipped).toBe(0);

    // Let's analyze the updates that were called
    const updateCalls = vi.mocked(pool.execute).mock.calls.filter(call => {
      const sql = call[0] as any;
      return typeof sql === 'string' && sql.includes('UPDATE scheduled_emails SET scheduled_at');
    });
    expect(updateCalls.length).toBe(3);

    // Get the scheduled times from the update calls
    const scheduledTimes: { [id: number]: Date } = {};
    for (const call of updateCalls) {
      const params = call[1] as any[] | undefined;
      if (params) {
        scheduledTimes[params[1] as number] = params[0] as Date;
      }
    }

    const t101 = scheduledTimes[101];
    const t102 = scheduledTimes[102];
    const t103 = scheduledTimes[103];

    expect(t101).toBeDefined();
    expect(t102).toBeDefined();
    expect(t103).toBeDefined();

    // Verify t103 is scheduled on the calendar day after t101
    expect(t103.getUTCDate()).toBe((t101.getUTCDate() % 31) + 1);

    // Verify t102 is scheduled exactly 2 days after t101 (3 days total delay - 1 day step 1 delay)
    const diff102And101 = t102.getTime() - t101.getTime();
    expect(diff102And101).toBe(2 * 24 * 60 * 60 * 1000);
  });
});
