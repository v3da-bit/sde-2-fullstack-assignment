# AI Usage

### 1. Tools Used
- We collaborated using the Antigravity assistant platform, utilizing automated tools for directory analysis, files edits (`replace_file_content` & `multi_replace_file_content`), command execution, and test execution.

### 2. Prompts That Worked Well
- **Detailed Boundary Assertion Prompt:** Asking the model to "Write a comprehensive concurrency test asserting that exactly N operations are allowed and exactly M are blocked, clearing Redis keys after each test run" led to the development of the thread safety test using `Promise.all` in `rateLimiter.test.ts`.
- **Calendar Rollover Specification Prompt:** Asking the model to "Draft a Vitest mock assertion checking that dates roll over to the start of the next calendar day rather than checking exact millisecond differences" led to the robust UTC calendar day assertions in `scheduler.test.ts`.

### 3. Times the AI Led Us Astray (and How We Caught It)
- **State Leakage with `mockImplementationOnce`:**
  - *The Mistake:* When writing the rate limiter daily limit test, the model proposed using `mockImplementationOnce` to alter the mailbox's daily limit configuration. Since the daily limit test executes multiple queries to `pool.execute`, the mock was exhausted on the first query and subsequent checks fell back to the global mock, causing the daily limit test to fail. 
  - *How we caught it:* We saw the Vitest daily limit assertion fail, analyzed the mock usage, and changed it to `mockImplementation`. We then encountered a state bleed where the overridden mock leaked into the concurrency test. We fully resolved this by wrapping the default mock setups inside a clean `beforeEach` block.
- **MySQL Mock Return Type Discrepancies:**
  - *The Mistake:* The model created a mock database return value of `[[{ id: 999... }]]`. 
  - *How we caught it:* The typescript compiler failed during `npm run typecheck`, complaining that a 2-element tuple is expected (`[QueryResult, FieldPacket[]]`). We resolved this by adding the second parameter to our mock arrays (`[[{ id: 999... }], []]`) and casting the mock implementation function `as any` to prevent further type resolution issues.
