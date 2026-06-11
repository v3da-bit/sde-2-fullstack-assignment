import { describe, it, expect, afterEach, vi, beforeEach } from 'vitest';
import { redis } from '../config/redis';
import { pool } from '../config/db';
import { checkAndIncrement, readQuota, getMailbox } from '../mailboxes/rateLimiter';

vi.mock('../config/db', () => ({
  pool: {
    execute: vi.fn(),
  },
}));

describe('Rate Limiter Tests', () => {
  beforeEach(() => {
    vi.mocked(pool.execute).mockImplementation((async (sql: any, params?: any) => {
      const queryStr = typeof sql === 'string' ? sql : (sql?.sql || '');
      if (queryStr.includes('FROM mailboxes')) {
        const mailboxId = params?.[0];
        if (mailboxId === 999) {
          return [[{ id: 999, user_id: 1, email: 'test@example.com', daily_limit: 5, hourly_limit: 2 }], []];
        }
        if (mailboxId === 888) {
          return [[{ id: 888, user_id: 1, email: 'concurrent@example.com', daily_limit: 10, hourly_limit: 10 }], []];
        }
      }
      return [[], []];
    }) as any);
  });

  afterEach(async () => {
    // Delete only the test-specific keys to avoid interfering with other databases/keys
    const keys = await redis.keys('rl:*');
    const testKeys = keys.filter(k => k.includes(':999:') || k.includes(':888:'));
    if (testKeys.length > 0) {
      await redis.del(...testKeys);
    }
  });

  it('should allow increments within mailbox limits', async () => {
    const mb = await getMailbox(999);
    expect(mb).not.toBeNull();
    expect(mb?.id).toBe(999);

    let res = await checkAndIncrement(999);
    expect(res.allowed).toBe(true);

    res = await checkAndIncrement(999);
    expect(res.allowed).toBe(true);
  });

  it('should enforce hourly limit (off-by-one check)', async () => {
    let res = await checkAndIncrement(999);
    expect(res.allowed).toBe(true); // 1st

    res = await checkAndIncrement(999);
    expect(res.allowed).toBe(true); // 2nd

    res = await checkAndIncrement(999);
    expect(res.allowed).toBe(false); // 3rd should be blocked
    if (!res.allowed) {
      expect(res.reason).toBe('hourly');
    }
  });

  it('should enforce daily limit (off-by-one check)', async () => {
    // mailbox 999 daily limit is 5
    // Make hourly limit higher temporarily so we only hit daily
    vi.mocked(pool.execute).mockImplementation((async (sql: any, params?: any) => {
      const queryStr = typeof sql === 'string' ? sql : (sql?.sql || '');
      if (queryStr.includes('FROM mailboxes')) {
        return [[{ id: 999, user_id: 1, email: 'test@example.com', daily_limit: 5, hourly_limit: 10 }], []];
      }
      return [[], []];
    }) as any);

    for (let i = 0; i < 5; i++) {
      const res = await checkAndIncrement(999);
      expect(res.allowed).toBe(true);
    }

    const res = await checkAndIncrement(999);
    expect(res.allowed).toBe(false);
    if (!res.allowed) {
      expect(res.reason).toBe('daily');
    }
  });

  it('should be thread-safe / atomic under high concurrency', async () => {
    const promises = Array.from({ length: 20 }, () => checkAndIncrement(888));
    const results = await Promise.all(promises);

    const allowedCount = results.filter(r => r.allowed).length;
    const blockedCount = results.filter(r => !r.allowed).length;

    expect(allowedCount).toBe(10);
    expect(blockedCount).toBe(10);
  });

  it('should read quota without polluting Redis keys', async () => {
    const quota = await readQuota(999);
    expect(quota).not.toBeNull();
    expect(quota?.daily.used).toBe(0);
    expect(quota?.hourly.used).toBe(0);

    const keys = await redis.keys('rl:*:999:*');
    expect(keys.length).toBe(0);
  });
});
