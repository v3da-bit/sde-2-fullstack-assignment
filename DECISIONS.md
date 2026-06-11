# Architectural Decisions & Trade-Offs

### 1. Pause / Resume Strategy & In-Flight Jobs
- **Eager Cancellation & Worker Safety Net:** When a sequence is paused, we actively remove all delayed jobs for that sequence from the BullMQ queue (`cancelDelayedJobs`). However, to handle the edge case where a job has already left the queue and is in-flight (currently running on a worker), we added a database status check inside the worker processor. This double-barrier design prevents wasted worker cycles while fully guaranteeing no emails are dispatched post-pause.
- **Limit-Aware Slot Allocator:** On resume, we recalculate send times starting from "now". Instead of dumping all emails back into the queue immediately, we implemented a virtual calendar slot allocator. For each email, it evaluates the hourly and daily limits of the target mailbox. If a limit is hit, the email is rolled forward to the next available block (next hour or next calendar day). This guarantees compliance with limits and preserves the original step delays relative to actual scheduled times.

### 2. Mailbox Quota UI
- **Smart Polling using Page Visibility API:** We implemented client-side polling with a 5-second cadence. To prevent database and network resource drain, we integrated the Page Visibility API. When the user minimizes the tab or switches windows, polling is completely halted. Polling resumes instantly when the tab becomes active.
- **No-Key-Pollution Read Path:** We refactored the quota read endpoint to avoid writing unneeded zero-values into Redis when no logs exist. This prevents Redis storage bloat while keeping client responses clean.

### 3. What to Change with Another Day
- **Database Index Optimization:** Add composite indexes on `scheduled_emails` (e.g., `(mailbox_id, status, scheduled_at)`) to optimize the slot allocator queries when dealing with millions of records.
- **Database Transactions:** Wrap the pause/resume sequence operations and email updates inside transactional blocks with `SELECT ... FOR UPDATE` locks to prevent any concurrent state-transition race conditions.

### 4. Conscious Non-Fixes / Omissions
- **WebSockets / Server-Sent Events:** We decided against WebSockets for real-time quota updates. While SSE or WebSockets would reduce poll frequency, the overhead of managing stateful persistent connections is unnecessary for a simple status dashboard. Visibility-based smart polling is robust, stateless, and significantly easier to scale.
