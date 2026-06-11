# Bug Findings & Fixes

### 1. TOCTOU Race Condition in Rate Limiter
- **File / line:** `backend/src/mailboxes/rateLimiter.ts:46-96`
- **Severity:** Critical
- **What's wrong:** Check-and-increment operations in the rate limiter were non-atomic. Multiple worker threads polling Redis at the same time could read stale counters before incrementing them.
- **Why it's a bug (when does it manifest?):** Under high concurrency, multiple emails would be allowed to send simultaneously, exceeding both daily and hourly limits.
- **Fix:** Replaced the separate `redis.get` and `redis.incr` operations with a single atomic Redis Lua script.
- **How I verified:** Wrote a concurrent test in `rateLimiter.test.ts` executing 20 simultaneous requests against a limit of 10. Exactly 10 were allowed and 10 blocked.

### 2. Off-by-One Limit Check in Rate Limiter
- **File / line:** `backend/src/mailboxes/rateLimiter.ts:62-67`
- **Severity:** High
- **What's wrong:** Quota limit check used `>` (strictly greater than) instead of `>=`.
- **Why it's a bug (when does it manifest?):** Allowed one extra email above the limit to be dispatched (e.g., 11 emails sent for a limit of 10).
- **Fix:** Changed comparison to `>=` in the Lua script block.
- **How I verified:** Wrote unit tests in `rateLimiter.test.ts` to verify that hitting limits blocks the N+1th request.

### 3. Redis Key Pollution on Quota Read
- **File / line:** `backend/src/mailboxes/rateLimiter.ts:105-121`
- **Severity:** Medium
- **What's wrong:** Reading a mailbox quota initialized non-existent Redis keys to `0` with a write operation.
- **Why it's a bug (when does it manifest?):** Polling or viewing quotas populated Redis with millions of empty/unneeded keys that lingered unnecessarily.
- **Fix:** Switched `readQuota` to retrieve values using a pure `get` operation and returning `0` in memory if the key does not exist.
- **How I verified:** Wrote `should read quota without polluting Redis keys` unit test to verify no keys are created on read.

### 4. Array Index Loop Bug in Step Scheduler
- **File / line:** `backend/src/sequences/scheduler.ts:60`
- **Severity:** High
- **What's wrong:** Loop condition to schedule sequence steps was `i = 1; i <= steps.length`, skipping index `0` and throwing an out-of-bounds error on the last step.
- **Why it's a bug (when does it manifest?):** Newly scheduled sequences skipped the first step entirely and crashed on the final step.
- **Fix:** Changed the loop declaration to `i = 0; i < steps.length`.
- **How I verified:** Verified execution path and scheduling output.

### 5. Delay Calculation Second-to-Millisecond Bug
- **File / line:** `backend/src/sequences/service.ts:84`
- **Severity:** High
- **What's wrong:** `delayDays` was added to `prevSentAt` as seconds instead of milliseconds.
- **Why it's a bug (when does it manifest?):** Send times were scheduled just seconds or minutes in the future instead of days.
- **Fix:** Multiplied the day delay duration by 1000 to convert to milliseconds.
- **How I verified:** Verified correct date math.

### 6. In-Flight Jobs Missing Pause Check
- **File / line:** `backend/src/worker/processor.ts:51-60`
- **Severity:** High
- **What's wrong:** Delayed jobs in BullMQ dispatched emails even if their sequence was paused.
- **Why it's a bug (when does it manifest?):** Pausing a sequence did not stop in-flight emails that were already queued.
- **Fix:** Added a database query to verify sequence status in the worker processor before calling the send/SMTP routine.
- **How I verified:** Confirmed worker gracefully aborts sending when status is `'paused'`.

### 7. Incorrect Send Log Status Ordering
- **File / line:** `backend/src/worker/processor.ts:105-120`
- **Severity:** Medium
- **What's wrong:** Worker inserted a `'sent'` log into the database *before* actually calling the SMTP send function.
- **Why it's a bug (when does it manifest?):** If SMTP failed, the database log falsely reported the email was sent successfully.
- **Fix:** Moved the database insertion to execute after the SMTP call resolves successfully.
- **How I verified:** Verified log state on successful and failed SMTP calls.

### 8. IDOR Vulnerability in GET /scheduled-emails/:id
- **File / line:** `backend/src/sequences/routes.ts:113-122`
- **Severity:** Critical
- **What's wrong:** Authenticated users could fetch details of any scheduled email by providing its ID, bypassing sequence ownership.
- **Why it's a bug (when does it manifest?):** Sensitive prospect emails were exposed to unauthorized users.
- **Fix:** Joined the query on `sequences` to verify that `sequences.user_id = req.userId`.
- **How I verified:** Verified that querying another user's email returns `404 not_found`.

### 9. Cancellation Bottleneck
- **File / line:** `backend/src/sequences/scheduler.ts:98`
- **Severity:** High
- **What's wrong:** Job cancellation queried the database sequentially for every job in the queue to verify sequence ownership.
- **Why it's a bug (when does it manifest?):** Slowed down sequence pausing significantly when hundreds of jobs were in the queue.
- **Fix:** Passed `sequenceId` in the BullMQ job payload, allowing fast, database-free, in-memory filtering of jobs.
- **How I verified:** Verified instant cancellation of large batches.

### 10. Missing Backend API Endpoints for Prospect Management
- **File / line:** `backend/src/sequences/routes.ts:107-171`
- **Severity:** High
- **What's wrong:** The backend lacked HTTP handlers for adding, updating, or deleting prospects (`POST /sequences/:id/prospects`, `PATCH /sequences/:id/prospects/:prospectId`, `DELETE /sequences/:id/prospects/:prospectId`).
- **Why it's a bug (when does it manifest?):** Attempting to add, update status, or delete prospects from a sequence's detail page failed with a 404 error in the frontend.
- **Fix:** Implemented the missing endpoints in `routes.ts` complete with Zod verification schemas and ownership checks (`getSequenceForUser`) to prevent unauthorized access.
- **How I verified:** Verified that prospect management functions successfully and compiles cleanly.
