# Storage format

Version 1.0, the number in [`VERSION`](VERSION). Every store says which version it holds, in its [format marker](#the-format-marker).

This folder is the one place where the storage format is written and edited. Programs in different languages share a queue by following it, on Redis, Postgres or SQLite.

- [The files here](#the-files-here)
- [The format marker](#the-format-marker)
- [The job](#the-job)
- [Tokens, times, ids and numbers](#tokens-times-ids-and-numbers)
  - [Numbers in the job record](#numbers-in-the-job-record)
- [State changes](#state-changes)
  - [Redis state changes](#redis-state-changes)
  - [SQL state changes](#sql-state-changes)
  - [Commands sent twice](#commands-sent-twice)
  - [What an attempt counts](#what-an-attempt-counts)
  - [Known format faults](#known-format-faults)
- [Retries](#retries)
- [Redis keys](#redis-keys)
- [The Redis job hash](#the-redis-job-hash)
- [Order on Redis](#order-on-redis)
- [Redis scripts](#redis-scripts)
- [Redis commands outside the scripts](#redis-commands-outside-the-scripts)
- [Intervals and limits](#intervals-and-limits)
- [Redis events](#redis-events)
- [Postgres and SQLite](#postgres-and-sqlite)
  - [Earlier SQL layouts](#earlier-sql-layouts)
- [Test vectors](#test-vectors)

## The files here

| Path | Holds | Edited by hand |
|------|-------|----------------|
| `VERSION` | The version of the format, major and minor | yes |
| `src/<name>.lua` | The source of one Redis script | yes |
| `src/shared/<piece>.lua` | A piece that several scripts use | yes |
| `lua/<name>.lua` | The finished script, complete, as it is loaded into Redis | no |
| `sql/postgres.sql`, `sql/sqlite.sql` | The schemas | yes |
| `vectors/*.json` | [Test data](#test-vectors) | no |
| `build.mjs` | Makes `lua/` and the source files of the Node packages | yes |
| `vectors.mjs` | Makes `vectors/` | yes |

In `src/`, a line `-- @include <piece>` stands for the text of `src/shared/<piece>.lua`. A line that starts with `---` is a note and is left out of the finished script.

After an edit in `src/`, `sql/` or `VERSION`, run `pnpm spec` and commit what it changes. The tests of the store packages fail while a derived file does not match its source.

Another language needs `lua/`, `sql/`, `vectors/` and this document. It loads the finished files byte for byte: Redis finds a script by the SHA-1 of its text, and a file starts with the empty line it has here.

## The format marker

Every store holds the version of the format it is written in, as two whole numbers:

| Store | Marker |
|-------|--------|
| Redis | The key `<p>:format` with the JSON text `{"major":1,"minor":0}` |
| Postgres and SQLite | The one row, with `id` 1, of the table `exyron_meta`: `major` and `minor` |

A new major version is one that a program for the old version must not write to. Under a new minor version, programs for the old one go on.

**On connecting**, a program reads the marker before it writes anything:

- The major version it knows, with any minor version: go on, and leave the marker as it is.
- Another major version: do not connect. Change nothing the store holds, neither tables nor a setting such as the journal mode of SQLite, and say which version the store holds and which one the program knows. SQLite itself may still move the `-wal` file of a crashed program into the database file when the refused program closes it.
- A marker that cannot be read counts as another major version: a wrong key type, text that is not JSON, a missing or fractional number, more than one row.
- No marker, or a table without a row: the store is new, or was filled before there was a marker and holds version 1. Postgres and SQLite can also hold [tables of an earlier layout](#earlier-sql-layouts), which a program refuses. Write the marker, unless the program must not change the store. Write it only if there still is none, then go by what the store holds: another program may have been first. On Redis that is `SET ... NX` and a second `GET`, in the SQL stores [one transaction with the tables](#postgres-and-sqlite).

**While the store is open**, the program reads the marker again every 20 seconds:

- Another major version now: start no more adds or claims, and hand back claimed jobs that have not started. A call that is already under way may still finish; a job it claims is handed back too. End a blocking wait; if it took an id all the same, run `activateJob` and hand back the job it returns. Jobs that run go on: confirm them and store their outcome under their token. Write nothing else: do not promote, recover, pause, resume or move a job by its status, and let held locks expire without releasing them.
- The marker is gone: write it again, as on connecting.
- The read fails, for example because the connection is lost: change nothing and read again at the next turn.

**A later major upgrade can rely on this.** It writes the new major version first, then waits for longer than two turns, over 40 seconds, so that every connected program has read it. It then makes sure that no job is `active` and no Redis `processing` list holds an id, and only then converts the store. Programs that know the old version no longer recover jobs by then, so the upgrade itself puts back those that nobody confirms.

Some programs notice too late for that. Stop them before the upgrade:

- One that was suspended or cut off all that time. It can write until its next turn after it is back.
- One whose calls wait in line for longer than a turn, for example because the store is very slow. The marker is read over the same connections as the jobs, so its turn comes late as well, and the store does not show it.
- One that may not run `CLIENT LIST` or `CLIENT UNBLOCK` on Redis: the current wait can run to its timeout, and subsequent blocking waits are capped at one second each after Redis refuses either command. With several queues taking turns on the blocking connection, those waits can add up to a few seconds.

## The job

A job has the same fields in every store. The name is that of the SQL column. On Redis some are packed, see [the job hash](#the-redis-job-hash).

| Field | Content | When it is not set |
|-------|---------|--------------------|
| `id` | Text that is not empty, unique in the store. An id is stored once: adding it again is refused, whatever became of the job | always set |
| `queue`, `name` | Text. The queue is named after the job unless the caller says otherwise. No queue may be named `job` or `lock`: [its Redis keys](#redis-keys) would be those of a job or a lock | always set |
| `payload` | JSON, including `null` | always set |
| `status` | `pending`, `scheduled`, `active`, `completed`, `failed` or `dead` | always set |
| `priority` | Whole number from -2147483648 to 2147483647. The highest leaves first | 0 |
| `tenant_id`, `idempotency_key` | Text | absent |
| `schema_version` | [Number](#numbers-in-the-job-record), the version of the payload | absent |
| `max_retries` | **Runs allowed in total**, the first included. 3 means three runs, not three retries. Not negative; 0 allows one run, like 1 | 3 |
| `attempt` | The run this is, or will be. 1 for a new job | 1 |
| `backoff` | `fixed`, `linear`, `exponential`, or `custom` for a function, which cannot be stored. A reader takes `custom` and any other text as `exponential` | `exponential` |
| `backoff_base`, `backoff_cap` | Milliseconds | absent: 1000 and 300000 apply |
| `backoff_jitter` | True or false | absent: true applies |
| `timeout` | Milliseconds a handler may run. 0 means no limit | 30000 |
| `workflow_id`, `step_id`, `parent_job_id`, `trace_id`, `span_id` | Text | absent |
| `run_at` | Due time for a scheduled job or delayed retry. No store hands the job out before it. On Postgres and SQLite the claim checks it; on Redis the job is in `scheduled` until then | absent |
| `cron` | Cron expression, text | absent |
| `deadline` | Time | absent |
| `result` | JSON. `null` is a result; no result is something else | absent |
| `error` | JSON object, see below | absent |
| `meta` | JSON object | `{}` |
| `completion_token` | The token of the last claim. It stays after the job has ended and while a retry waits. On Redis, a call that moves a job by its status and not under its token (replay, retry, purge) clears it | empty or null |
| `created_at` | Time | always set |
| `started_at` | Time of the last claim. It stays while a retry waits | absent |
| `completed_at` | Time of the last recorded completion. Other transitions can leave it in place | absent |

Text that is set but empty (`""`) is kept and differs from text that is not set.

**`error`** has `message` (text) and `retryable` (true or false), and may have `code`, `category` (`transient`, `validation`, `rate-limit`, `fatal` or `unknown`) and `stack`, all text. A failed run stores only `message`, which is the reason, and `retryable`, which is true when the job goes back to its queue and false when it does not. The other keys appear only when a caller stores an error of its own, with the job or by an update.

**What a writer refuses.** Before it stores anything: an empty id, a job without a payload, a negative `max_retries`, a job supplied with status `active` (`INVALID_JOB`), a `priority` that is a fraction, not a number or outside 32 bits, and a queue named `job` or `lock`, which it also refuses to claim from, pause or recover. Redis checks the destination of `ackAndFetch` before completing the held job. An update may name neither `id`, `queue` nor `status`, and the same rule holds for its `priority`. In a bulk add or a group of operations, one such priority refuses the whole. The writer enforces these rules because the scripts and schemas do not check them.

**What a reader does with a broken record.** A claimed job with invalid JSON goes to the dead letters with the reason, and the other jobs of the claim are handed out. The Redis adapter also dead-letters a claimed hash with no `payload` field or an `id` that differs from its index id. It uses the index id and the token of the claim. Reading a job without claiming it gives a broken JSON field as not set.

A result is written only when there is one. A completion without a result leaves whatever result the job had. When a new job is stored with `null` as its result or error, neither is written.

## Tokens, times, ids and numbers

| Thing | Rule |
|-------|------|
| Completion token | Nonempty text generated when an entry is claimed. Keep it as it came, compare it whole and never take it apart. The Redis scripts make `<id>:<seconds><microseconds>` from the server clock, with the microseconds unpadded. When `activateJob` claims the id parked by a blocking wait, it uses the supplied `<id>:<uuid>` token instead. The SQL stores use a random UUID |
| Lock token | Text that is not empty, new for each acquisition. Node uses a random UUID |
| Job id | Text that is not empty, of any other form. The core makes [ULIDs](https://github.com/ulid/spec). Other parts make other ids (`<base 36 time>-<random>`, `compensation-<workflow>-<step>`, `fused-<time>-<random>`). Do not validate an id as a ULID and do not sort by it. An id may contain colons |
| Time text | UTC with exactly three decimals: `2026-01-02T03:04:05.678Z`. SQLite compares times as text, so a missing zero breaks the order |
| Time in milliseconds | Digits since 1970. Used in the Redis field `run_at` and in the scores of `active`, `dead` and `scheduled` |
| Time in seconds | Digits. Only `ts` in the messages on the Redis channel |
| Arrival number | 19 digits with zeros in front, so that text order is number order. Taken from a counter in Redis |
| Whole numbers, priority | See [numbers in the job record](#numbers-in-the-job-record) |
| Numbers in JSON | Node reads them as 64-bit floating point, so whole numbers are exact up to 2^53 - 1. Send larger ones as text |
| JSON text | UTF-8. Key order and spacing carry no meaning |

Which clock writes a time matters when machines disagree:

| Clock | Times |
|-------|-------|
| The program | `created_at`, `started_at`, `completed_at`, a `run_at` that the caller names as a date, the SQL lock expiration, and on SQLite also the `run_at` of a delayed retry, whether a job is due, `paused_at`, `confirmed_at` and the age that recovery checks |
| The Redis server | Whether a job is due, the `run_at` of a delayed retry, the scores of `active` and `dead`, script-generated claim tokens, the age that recovery checks, `ts` and the expiry of Redis locks |
| The Postgres server | Whether a job is due, the `run_at` of a delayed retry, `confirmed_at`, the age that recovery checks, `paused_at` and `acquired_at` |

So a machine whose clock is wrong starts neither a delayed job nor a retry too early or too late, unless the store is SQLite. A date is taken as it is: a program that computes one from its own clock passes the error of that clock on.

### Numbers in the job record

- `priority` is a whole number within 32 bits on every store, and a writer refuses any other. A Redis store that was filled before this rule can still hold fractions, which order its jobs.
- For the other fields, whole numbers are the only values that all three stores take. Redis and SQLite also take a fraction; Postgres refuses it. A program that writes jobs for more than one kind of store should use whole numbers.
- In Postgres, `attempt`, `max_retries` and `schema_version` go up to 2147483647. `timeout`, `backoff_base` and `backoff_cap` have 64 bits. The Node driver gives those as text, and the package makes numbers of them, exact up to 2^53 - 1.
- A reader accepts everything that the table says a store can give back.

What happens to a fraction in the other fields:

| Field | Redis | SQLite | Postgres |
|-------|-------|--------|----------|
| `attempt` | Kept, and read as a whole number | Kept and given back | Refused |
| `max_retries` | Kept, and read as a whole number | Kept and given back | Refused |
| `schema_version` | Kept and given back | Kept and given back | Refused |
| `timeout` | Kept and given back | Kept and given back | Refused |
| `backoff_base` | Kept and given back | Kept and given back | Refused |
| `backoff_cap` | Kept and given back | Kept and given back | Refused |

Node reads `attempt` and `max_retries` with `parseInt` in base 10, which takes a leading `+` or `-` and then stops at the first character that is not a digit. 2.5 reads as 2, and -2.5 as -2. A number that JavaScript writes with an exponent reads as the digits before it: `1e-7` and `1e21` both read as 1. The record keeps the fraction: a retry on Redis turns an `attempt` of 1.5 into 2.5, which is read as 2. On Redis, a hand-back that counts an attempt fails for a record with a fractional `attempt`, and the job stays `active`. The delay before a retry is computed from these fields and then [rounded](#retries).

## State changes

### Redis state changes

The scripts keep a job in the one index that its status asks for:

| Status | Index |
|--------|-------|
| `pending` | One of `ready`, `priority` and `processing` of its queue; `scheduled` while a job waits for its time, such as a retry for its delay, and then the record has `_scheduled_member` |
| `scheduled` | `scheduled`, with `_scheduled_member` |
| `active` | `active` of its queue |
| `dead` | `dead` of its queue |
| `completed`, `failed` | None |

A program must not write `status`, `priority`, `queue` or an index past the scripts.

The table names job indexes. Queue registration and events are described under [Redis keys](#redis-keys) and [Redis events](#redis-events). A key used by a Redis command must have the type that command expects. An absent key is allowed by the type prechecks. The checks column calls out explicit preflight type checks as well as the conditions for acting. A failed command can leave earlier writes in place.

In the table, **arrive** means assign a new `_arrival` from the queue's `seq`, then add the id to `ready` at priority 0 or the arrival and id to `priority` otherwise. **Leave** means remove the entry of a waiting job: the member in `scheduled` if the record has `_scheduled_member`, otherwise the arrival and id in `priority`, or else the id in `ready`, or else in `processing`. **Put back** means set `pending`, clear `started_at` and `completion_token` to empty, keep `_arrival` or allocate one if absent, and add to `priority` for any priority. The helper requires the hash to have some status. **Claim fields** are `status = active`, the caller's `started_at` and the new token. **Completion fields** are `status = completed`, the caller's `completed_at` and a nonempty result argument when given.

| Script | Checks before it acts | Job record writes | Adds to | Removes from |
|--------|-----------------------|-------------------|---------|--------------|
| [enqueueJob](#enqueuejob) | The job key must not exist. Checks the chosen waiting key type. No pause check | Writes supplied fields, including supplied status, and arrives | `ready` or `priority` in the supplied queue | Nothing |
| [enqueueJobs](#enqueuejobs) | Checks both supplied waiting key types before reserving arrivals. Each job key must not exist. No pause check | Writes supplied fields and consecutive arrivals | `ready` or `priority` in the supplied queue | Nothing. A refused job changes nothing but uses up its arrival number, unless it is one of a first call that [stores no job](#enqueuejobs) |
| [scheduleJob](#schedulejob) | The job key must not exist. Compares the due time with the clock of Redis, unless the job is to wait for a promotion in any case. If it arrives, checks both waiting key types. No pause check | Writes supplied fields, including supplied status. If due, arrives. Otherwise also writes millisecond `run_at` and new `_scheduled_member` from `scheduled-seq` | `ready` or `priority` in the supplied queue if due, otherwise `scheduled` | Nothing |
| [promoteJobs](#promotejobs) | Takes delayed scores up to the present time of Redis, as many as the limit allows. Moves a job only if its record has a queue and names this very member in `_scheduled_member`, and checks that queue's two waiting key types. No pause check | Arrives, sets `pending` and deletes `_scheduled_member`. Keeps `run_at` | `ready` or `priority` in the hash's queue | Each selected delayed member, also one that no record names |
| [lookForJobs](#lookforjobs) | As `promoteJobs` for the delayed jobs. Then reads whether the waiting keys of the supplied queues exist | As `promoteJobs` | As `promoteJobs` | As `promoteJobs` |
| [claimJobs](#claimjobs) | Checks the supplied queue is unpaused and the selected hash has an `id`. Checks neither its queue, status, token nor `run_at` | Claim fields | `active` in the supplied queue | Selected `ready` or `priority` entry, and unusable candidates encountered on the way |
| [activateJob](#activatejob) | Checks parked id is in `processing`. If its arrival is missing, checks the hash exists. Checks supplied queue pause and whether `priority` should go first. A competing priority hash must have an `id`, and that branch prechecks the active key type. No stored queue, claim status, token or due-time check | Claim fields on the parked job or winning priority job. If paused or a priority job wins, puts back the parked hash if it has a status | `active` for the job claimed, `priority` for a parked job put back | Parked id from `processing` on handling it, including a missing hash. Consumes winning or unusable priority members. A failed put-back or a claim error can leave the parked id in `processing`, where recovery finds it |
| [ackJob](#ackjob) | Requires `active` and the exact token. An empty token stands for a record without one. No pause check. Active and stream commands require their respective key types | Completion fields | Nothing | `active` in the stored queue. On a thrown error it tries to restore a missing active lease if the hash still says `active` |
| [ackAndClaim](#ackandclaim) | Same completion guard as `ackJob`. Checks destination pause before claiming. A ready candidate needs a nonempty hash, a priority candidate an `id` field. No claim status, token, queue match or due-time check | Completion fields, and claim fields if there is a next job | `active` in the destination queue when claiming | `active` in the completed hash's queue. Removes the chosen waiting entry and drops unusable candidates. On completion failure it restores a popped ready id, leaves a selected priority member in place and undoes the provisional claim |
| [nackJob](#nackjob) | Requires stored queue, and a `_nack` other than the id of this call. With a token, an empty one included, requires `active` and the exact token, as in `ackJob`. With the token omitted, requires a status list. A supplied status list must match in all modes. No pause check. Prechecks the types of the keys it will change | `dead` or `fail`: sets terminal status and writes error even if empty. `requeue`: sets `pending`, increments attempt (from 1 if absent), writes nonempty error, and either stores due time and new delayed pointer or clears due time and arrives. All three: write the id of the call to `_nack`, and with the token omitted, `completion_token` is set to empty | `dead` for dead letter, `scheduled` for positive retry delay, otherwise `ready` or `priority` for immediate retry. None for `fail` | `active` in the stored queue, `dead` when a dead job is retried or failed, and in all modes a waiting job leaves |
| [returnHeldJobs](#returnheldjobs) | Requires `active` and exact token for each id. Checks active key type before returning a match and priority key type before incrementing an attempt. No stored queue or pause check | Puts back and adds the supplied attempt increment if nonzero | `priority` | `active` in supplied queue |
| [confirmJobs](#confirmjobs) | Requires `active` and exact token for each id. No stored queue or pause check | Nothing | Adds or refreshes id in supplied `active`, using Redis time | Nothing. The script reports the ids that do not match |
| [recoverJobs](#recoverjobs) | Uses Redis time to select old `active` scores. Active candidates must still have status `active` to be put back. Tries every `processing` id present at entry, requiring a status to put it back. No token, stored queue or pause check | Puts back recoverable hashes with no attempt increment | `priority` for recovered ids | `processing` heads on success or a missing status. Stale `active` members after successful read and, where applicable, successful put-back. Processing errors rotate the id to the tail. Read or put-back errors leave stale active members |
| [updateJob](#updatejob) | The record must have a status. With a token, requires `active` and the exact token. If a waiting job gets a new priority, checks both waiting key types. No pause check | Writes supplied field/value pairs. The adapter refuses updates naming `id`, `queue` or `status` | `priority`, with the arrival number it had, for a job from `ready` or `priority` that gets a new priority | The old `ready` or `priority` entry of that job. A job in `processing`, `scheduled` or `active` stays there and has the new priority from the next time it waits |
| [releaseOwnedLock](#releaseownedlock) | Reads a string lock and compares its value to the supplied token | Nothing | Nothing | Nothing from job indexes. Deletes the lock key on match |

### SQL state changes

These rules apply to both Postgres and SQLite. An update by id must check its conditions in the same atomic operation as its write. The Postgres adapter claims and promotes with one statement each, which selects with `FOR UPDATE SKIP LOCKED`, updates all jobs it selected and returns them in the order of the selection. The server makes the tokens. SQLite selects and updates in one transaction that begins as a write (`BEGIN IMMEDIATE`), and so does every other transaction that reads and then writes: one that begins as a read fails if another process writes in between. An equivalent implementation must prevent a stale selection from overwriting a competing transition.

| Step | Condition | Writes | What must be atomic |
|------|-----------|--------|---------------------|
| Add | Id must be new, or the add is refused. Ordinary enqueue uses the supplied status. The job constructor supplies `scheduled` for a future time and `pending` otherwise | Whole row, with NULL completion token. Explicit scheduling forces `scheduled` and sets `run_at` | Uniqueness check and insert. Bulk add uses one transaction |
| Claim | Queue matches and is unpaused. Status `pending`, with `run_at` NULL or at most the claim time. Select by `priority DESC, created_at ASC, seq ASC` up to the limit | `active`, caller's `started_at`, `confirmed_at` as now, new UUID token | Pause check, selection and claim writes. Postgres uses one statement, SQLite one transaction |
| Complete | By id, status `active` and matching token. Without a token, only a row whose token is NULL | `completed`, caller's `completed_at`, and result if supplied | Guard and update |
| Fail, retry mode | By id. Status `active` and matching token as for complete, unless the caller supplies no token but the allowed statuses. If allowed statuses are supplied, must match one | `pending`, increments `attempt`, `run_at` is now plus delay, by the clock that [decides when a job is due](#tokens-times-ids-and-numbers), or NULL without a delay. Replaces error only when a reason was supplied | Guards, increment and update |
| Fail, dead-letter mode | Same guards as retry | `dead`, error JSON from reason or NULL | Guards and update |
| Fail, terminal mode | Same guards as retry. Purge uses the allowed status `dead` and omits the token | `failed`, error JSON from reason or NULL | Guards and update |
| Put back | By id, status `active` and matching token | `pending`, clears `started_at`, `confirmed_at` and token to NULL, optionally increments `attempt`. Keeps `run_at`, `created_at` and `seq`, so the job has its old place | Guard and update for each job. Postgres uses one batch update, SQLite one transaction |
| Confirm | By id, status `active` and matching token, for all jobs that the process holds in one statement | `confirmed_at` as now | Guard and update. Never wait for a row that another transaction has locked: Postgres skips it (`FOR UPDATE SKIP LOCKED`), it still counts as held, and the next turn confirms it. A job that is no longer active under its token is not held: stop confirming it |
| Recover | Queue matches, status `active`, `confirmed_at` at least the given age old. No pause check | As put back, without an attempt | Guard and update in one statement. Postgres skips rows that another transaction has locked |
| Promote | Status `scheduled` with `run_at` at most now, which is the server's time on Postgres and the caller's on SQLite. Select by ascending `run_at` up to the limit, including paused queues | `pending`. Keeps `run_at` | Selection and update. Postgres uses one statement, SQLite one transaction |
| Replay | By id, from allowed source statuses (`dead` or `failed` according to the caller), with no token | Retry without delay or reason. Sets `pending`, increments attempt and clears `run_at`, keeping the old error | Source status check, increment and update |
| Update | By id. If a token is supplied, requires `active` and matching token. A missing row is reported and not created. An update naming `id`, `queue` or `status` is refused before anything is written | Supplied `priority`, `attempt`, `result`, `error` and `meta` | Guard and write. SQL adapters run a group of atomic operations in one transaction |

### Commands sent twice

A client that sends a command again after it lost the connection, as ioredis and go-redis do unless told otherwise, can meet the effect of its own first try. The second try is then refused although the first one worked. Every writer that resends must settle such a refusal by reading the record, and only when the connection dropped during that very call:

| Refused | It was this call's own first try if |
|---------|-------------------------------------|
| Add, bulk add, schedule | `id`, `queue`, `name` and `created_at` of the record all equal those of the job. A later occurrence of an id in the same bulk add stays refused |
| Complete | The job is `completed` under this token. The script answers 2 instead of 0 |
| Retry, dead letter, fail | `_nack` of the record is the id of this call. Each call has a new one, and a call that is sent again keeps its id. The script answers 2 and changes nothing, also if another worker has the retry by then. Once another retry, dead letter or failure has replaced the id, the answer is that of a new call, usually 0 |

Without a dropped connection every refusal stands, 2 included. When the reply of an `ackAndClaim` is lost, the job it claimed is known to nobody: it stays `active`, and recovery puts it back once it is overdue.

### What an attempt counts

During a pause or shutdown, hand-back counts an attempt only when the handler was still running when shutdown reached its limit.

A replayed job keeps counting. A job that died on run 3 of 3 becomes attempt 4, so it runs once more and dies again if that run fails.

### Known format faults

A later format version will close these faults. Callers must avoid relying on them.

- **Redis recognizes only the last retry, dead letter or failure of a job when it is sent twice.** The [rule](#commands-sent-twice) needs the id of the call in the record, and the next such call replaces it. If that happens before the first one arrives again, a call under a token is refused, although it worked. A call that only names statuses applies twice if the job is in one of them, which can take another worker's claim and count one attempt too many. The library itself names only `dead` and `failed`.
- **Redis key names can still collide.** The key of a job is `<p>:job:<id>`, so a queue whose name starts with `job:` or `lock:` can share a key with a job or lock. For example, `<p>:job:a:ready` is both the ready list of the queue `job:a` and the hash of the job `a:ready`.
- **A job key that is not a hash stops a Redis claim.** The claim that reaches such an id fails with `WRONGTYPE`. No script makes such a key.
- **Some Redis claim selectors drop the waiting index entry for a hash missing its `id` field before the adapter can dead-letter it.** If the stored `id` differs from the claimed id, the adapter dead-letters the job. The dead-letter count includes it and the list omits it. Use the claimed id to read or replay it.

## Retries

A handler failure is retried or dead-lettered. Status `failed` is used when a remote worker refuses a job, when crash recovery is configured to fail it, or when a dead job is purged.

After a handler fails:

1. **Category.** If the error has a text field `category`, that is the category. Otherwise the message decides, ignoring case, by the first rule that matches: `timeout`, `econnrefused` or `econnreset` in it means `transient`; `validation` or `invalid` means `validation`; `rate limit` means `rate-limit`. Anything else is `unknown`. The text stored for an error without a message is never empty, and does not decide: it names the errors bundled in it, or its code or name, which is `Error` in the vectors.
2. **Decision.** `fatal` and `validation` are dead-lettered. Any other category, one with an unknown name included, is retried while `attempt < max_retries`, and dead-lettered after that.
3. **Delay**, from the number of the run that failed:

| `backoff` | Delay in milliseconds |
|-----------|-----------------------|
| `fixed` | `base` |
| `linear` | `base * attempt` |
| `exponential` | `base * 2^(attempt - 1)` |

The delay is limited to `backoff_cap`. With jitter it is then moved by a random amount of up to 25% either way, so it can pass the cap. Last, it is rounded to a whole number, halves upwards.

These also end a run:

- A run that passes its `timeout` fails with a transient error. It follows the same attempt limit as other transient failures and goes to the dead letters on its last allowed run.
- A job whose name has no handler in the process is dead-lettered. Give programs that know different job names different queues.
- A handler may ask for the dead letters, with a reason, or explicitly requeue with a delay it names. Explicit requeue bypasses the retry limit and supplies no new error.

For a handler failure with backoff up to one second, a worker waits with the job still active and passes any delay remaining at shutdown to the store. For longer backoff, it passes the full delay directly. The [state tables](#state-changes) describe the retry writes and index changes.

## Redis keys

`<p>` is the key prefix, `exyron` unless set otherwise, and `<q>` a queue name. Both are used as they are, with nothing escaped. Every key and channel starts with `<p>:`.

| Key | Type | Content | Written by |
|-----|------|---------|------------|
| `<p>:format` | string | The [format marker](#the-format-marker) | `SET NX` |
| `<p>:job:<id>` | hash | One [job](#the-redis-job-hash). Never expires | See [Redis state changes](#redis-state-changes) and [commands outside the scripts](#redis-commands-outside-the-scripts) |
| `<p>:<q>:ready` | list | Ids of the waiting jobs that arrived with priority 0. New ones enter at the left, the next to leave is at the right | In: `enqueueJob`, `enqueueJobs`, `scheduleJob`, `nackJob`, `promoteJobs`. Out: `claimJobs`, `ackAndClaim`, `BRPOPLPUSH`, and `nackJob` and `updateJob` for a waiting job |
| `<p>:<q>:priority` | sorted set | Waiting jobs with another priority, and jobs handed back, whatever their priority. Score: the priority, negated. Member: arrival number, `:`, id | In: `enqueueJob`, `enqueueJobs`, `scheduleJob`, `nackJob`, `promoteJobs`, `returnHeldJobs`, `recoverJobs`, `activateJob`, `updateJob`. Out: `claimJobs`, `ackAndClaim`, `activateJob`, and `nackJob` and `updateJob` for a waiting job |
| `<p>:<q>:seq` | string | Counter of arrival numbers for both of the above | `enqueueJob`, `enqueueJobs`, `scheduleJob`, `nackJob`, `promoteJobs`; the scripts that put a job back use it only for a record without an arrival number |
| `<p>:<q>:active` | sorted set | Ids of the jobs handed out. Score: when their holder last confirmed them | In: `claimJobs`, `activateJob`, `ackAndClaim`, `confirmJobs`, and `ackJob` when it restores a lease after an error. Out: `ackJob`, `ackAndClaim`, `nackJob`, `returnHeldJobs`, `recoverJobs` |
| `<p>:<q>:processing` | list | Ids that a blocking wait took and that are not activated yet | In: `BRPOPLPUSH`. Out: `activateJob`, `recoverJobs`, and `nackJob` for a waiting job |
| `<p>:<q>:dead` | sorted set | Ids of the dead jobs. Score: when they died | In: `nackJob`. Out: `nackJob` |
| `<p>:<q>:events` | channel | [Messages](#redis-events) about jobs that completed or died | `ackJob`, `ackAndClaim`, `nackJob` |
| `<p>:<q>:events:stream` | stream | About the last 500 of them | `ackJob`, `ackAndClaim`, `nackJob` |
| `<p>:scheduled` | sorted set | Delayed jobs of **all** queues, delayed retries included. Score: the due time. Member: arrival number, `:`, id | In: `scheduleJob`, `nackJob`. Out: `promoteJobs`, and `nackJob` for a waiting job |
| `<p>:scheduled-seq` | string | Counter of the arrival numbers in `scheduled` | `scheduleJob`, `nackJob` |
| `<p>:paused` | set | Names of the paused queues | `SADD`, `SREM` |
| `<p>:queues` | set | Names of the queues that have held a job. No name is ever removed | `enqueueJob`, `enqueueJobs`, `scheduleJob` |
| `<p>:lock:<name>` | string that expires | The token of the lock's holder | `SET NX PX`, `releaseOwnedLock` |

The scripts build the names of some of these keys themselves, from a prefix or from the `queue` field of a job, and some take a prefix in `KEYS`. Redis Cluster is therefore not supported.

The [Redis state table](#redis-state-changes) defines index membership by operation. The [known format faults](#known-format-faults) describe key collisions.

**`<p>:queues`.** `enqueueJob` and `enqueueJobs` add the name with the first job they store while the queue's counter `seq` leaves 0. If that fails, or if `enqueueJobs` stores no job, the counter is set back so that the next call tries again. `scheduleJob` adds the name its caller passes: pass it until one call for that queue has succeeded, and an empty text from then on. A store that was filled before this set existed lists a queue once a job is scheduled into it, or once its name is added by hand.

**Counting.** Without reading any job: pending is `LLEN ready` + `ZCARD priority` + `LLEN processing`, active is `ZCARD active`, dead is `ZCARD dead`. A retry that waits for its delay is in none of them. These are index counts. A member can add to a count even when its stored status differs. Counts by stored status require reading the job hashes.

**Listing.** There is no index. `SCAN` with `<p>:job:*` and `TYPE hash`, with `*`, `?`, `[`, `]` and the backslash escaped in the prefix. Take a hash as a job only if its `id` field is what follows `<p>:job:` in the key: the pattern also matches the keys of a queue named `job` and of a prefix that starts with `<p>:job`.

### Earlier layouts

Before version 1.0, and not read by it: `ready` was pushed and popped at the same end; `active` was a plain set and each job hash had a `_started_ms` field; the pause flag was a key for each queue outside the prefix (`<encoded prefix>/paused/<encoded queue>`); `seq` and `scheduled-seq` did not exist, and `priority` and `scheduled` held bare job ids; a lock held `1`. Empty the queues, or start from an empty key space, before switching.

## The Redis job hash

Written when a job is stored, all as text:

| Field | Content |
|-------|---------|
| `id`, `queue`, `name`, `status` | Text |
| `payload` | JSON |
| `priority`, `attempt`, `max_retries` | Decimal number, see [numbers in the job record](#numbers-in-the-job-record) |
| `completion_token` | Empty until the job is claimed |
| `created_at`, `started_at`, `completed_at` | Time text; empty when not set |
| `_ext` | JSON object with the fields that are read seldom |
| `_arrival` | The arrival number, written by the script. Ordinary enqueue assigns it immediately. Explicit scheduling assigns a delayed member separately, and promotion assigns the ready arrival number |

`_ext` always has `backoff`, `timeout` and `meta`. It has these only when they are set: `tenant_id`, `idempotency_key`, `schema_version`, `backoff_base`, `backoff_cap`, `backoff_jitter`, `workflow_id`, `step_id`, `parent_job_id`, `trace_id`, `span_id`, `run_at`, `cron`, `deadline`, `result`, `error`. Numbers, booleans, `result`, `error` and `meta` are JSON values in it, not JSON inside text. `run_at` and `deadline` are time text.

Four of these can change later. A script cannot rewrite `_ext`, so the new value goes into a field of its own, and **that field wins over `_ext`**:

| Field | Content | Written by | Wins |
|-------|---------|------------|------|
| `run_at` | Milliseconds, or empty for no time | `scheduleJob`, `nackJob` | When the field exists, also when it is empty |
| `result` | JSON | `ackJob`, `ackAndClaim`, an update | When it is not empty. `null` is a result |
| `error` | JSON | `nackJob`, an update | When it is not empty |
| `meta` | JSON | An update | When it is not empty |

An update may also set `priority` and `attempt`, which are fields of their own anyway. The adapters and the handler context refuse updates naming `id`, `queue` or `status`.

`_scheduled_member` is the job's member in `<p>:scheduled`. It records the member allocated on explicit scheduling or delayed retry. Promotion deletes it, and so does `nackJob` when the job leaves `scheduled`.

`_nack` is the id of the last call of `nackJob` that changed the job. It tells [a call that was sent twice](#commands-sent-twice).

Three rules for readers:

- `run_at` holds milliseconds when it is all digits, and time text otherwise.
- A field that is missing has the default from [the job](#the-job).
- The Node package also reads a hash without `_ext`, with each of the packed fields as a field of its own. Nothing writes that form, and a new implementation can leave it out.

## Order on Redis

A claim takes the job with the highest priority, and within one priority the one with the lowest arrival number. Two structures hold the waiting jobs, so it compares the first member of `priority` with the right end of `ready`, which counts as priority 0:

- Score below 0: the member goes first.
- Score above 0: the job in `ready` goes first.
- Score 0: the lower `_arrival` goes first. A job in `ready` without the field goes first.

The claim paths discard missing candidates. The [state table](#redis-state-changes) gives the candidate check for each path.

Each enqueue of a job that is due, retry without a delay and promotion gives a job a new arrival number, behind the jobs that wait. A job that is handed back or recovered keeps its number if it has one, or gets a new one otherwise. That is why it goes into `priority` even with priority 0. Delayed jobs that are due at the same time are promoted in the order in which they were scheduled.

## Redis scripts

15 scripts, for Redis 6.0.6 or later. "Prefix" is `<p>:` and "job prefix" is `<p>:job:`; other names stand for the keys above. `KEYS` and `ARGV` are in order, and arguments are text.

A wrong key type can produce a `WRONGTYPE` error, a per-item refusal in bulk enqueue or a deferred recovery attempt. The [state table](#redis-state-changes) identifies the explicit checks. Redis does not roll back writes already made by a script that errors.

**Job data.** Three scripts return a claimed job as `id, token, data`. `data` is a JSON array of field names and values in turn: the hash as it was, followed by the new `status`, `started_at` and `completion_token`. A name can be in it twice, and the last one wins.

### enqueueJob

Stores one job with its supplied status and adds it to a waiting index. Claims do not check `run_at`, so a job that has a time must go through [scheduleJob](#schedulejob) instead, also one of a bulk add.

- KEYS: job hash, `seq`, `ready`, `priority`, `queues`
- ARGV: id, priority, then field and value of each hash field except `_arrival`
- Returns 1, or 0 without a change if the id is taken

### enqueueJobs

Stores jobs of one queue in one call, none of them with a time. Node sends at most 512 in a call.

- KEYS: job prefix, `seq`, `ready`, `priority`, `queues`
- ARGV: number of fields, the field names, then for each job: id, priority and the values in the order of the names
- Returns the one-based position and message, in turn, for each job that could not be stored. The reply is empty if all were stored. The message is `EXISTS` if the id is taken

All jobs get consecutive arrival numbers in the order given. A job that is refused, because its id is taken or its key is not a hash, uses up its number and does not stop the others. Only if the queue's `seq` was 0 and no job of the call is stored are the numbers given back, and the queue's name is not added to `<p>:queues`. An id that occurs twice in a call is stored the first time and refused the second.

### scheduleJob

Stores one job that has a time. The clock of Redis decides whether that time has come. If it has, the job arrives in its queue at once, otherwise it waits in `scheduled`.

- KEYS: job hash, `scheduled`, `scheduled-seq`, `queues`, then of the job's queue: `seq`, `ready`, `priority`
- ARGV: due time in milliseconds, id, the queue's name or an empty text, the priority, then field and value of each hash field. An empty text for the priority makes the job wait for a promotion even if it is due, as a job with status `scheduled` must. The adapter supplies the job's own status, which is `scheduled` for a job made with a future time, and includes the same due time as time text in `_ext`
- Returns 1, or 0 without a change if the id is taken

### promoteJobs

Moves delayed jobs that are due to the end of their queues, in the order of their due times.

- KEYS: `scheduled`, job prefix, prefix
- ARGV: the most to move
- Returns the ids that were moved

The clock of Redis decides what is due. It serves all queues at once, including paused queues, following the score and hash checks in the [Redis state table](#redis-state-changes).

### lookForJobs

What a worker asks for while it [waits for a job](#redis-commands-outside-the-scripts). Moves due jobs as `promoteJobs` does, then tells which queues have a job.

- KEYS: `scheduled`, job prefix, prefix, `paused`
- ARGV: the most to move, a queue whose pause is asked for or an empty text, then the names of the queues that are waited for
- Returns 1 if the queue asked for is paused or 0, the number of entries removed from `scheduled`, then the names of those queues that have an entry in `ready` or `priority`

An error while moving jobs sets the removal count to 0 and the script still checks for waiting jobs.

### claimJobs

Takes jobs from a queue.

- KEYS: `ready`, `active`, job prefix, `priority`, `paused`
- ARGV: the most to take, `started_at`, queue name
- Returns `id, token, data` for each job, in one flat list. Empty if there is none or the queue is paused

### activateJob

Claims the job that a [blocking wait](#redis-commands-outside-the-scripts) left in `processing`.

- KEYS: `active`, job prefix, `paused`, `processing`, `priority`, `seq`
- ARGV: a token the caller made, `started_at`, id, queue name
- Returns `id, token, data`, or nil

**The job it returns may be another one.** If a job in `priority` should go first, that one is claimed, under a token the script makes, and the waiting one goes back to its place. Always use the id and token that come back.

It returns nil if the id is no longer in `processing`, if the job has no record, or if the queue is paused. A missing hash is discarded from `processing`. When paused, the script tries to put the parked job back before removing its processing entry.

### ackJob

Completes a job.

- KEYS: job hash, prefix
- ARGV: token or an empty text, `completed_at`, id, and the result as JSON, which may be empty or left out
- Returns 1. Without a change: 2 if the job is completed under this very token, [which matters to a call sent twice](#commands-sent-twice), and 0 if it is not active under it for any other reason

It removes the active entry, adds to the stream, writes the completion and publishes. Its error path attempts to restore a missing active lease as described in the [state table](#redis-state-changes).

### ackAndClaim

Completes a job and claims the next one, which may be from another queue.

- KEYS: job hash, prefix, then of the queue to claim from: `ready`, `active`; then job prefix, `priority` of that queue, `paused`
- ARGV: token or an empty text, `completed_at`, id, result as JSON or an empty text, name of the queue to claim from
- Returns `{0}` or `{2}` if the completion was refused, as in `ackJob`, `{1}` if there is no next job or its queue is paused, and otherwise `{1, id, token, data}`

The [state table](#redis-state-changes) describes the restoration it attempts on error.

### nackJob

Ends a claim without completing the job. Also replays and purges.

- KEYS: job hash, prefix
- ARGV:
  1. id
  2. mode: `requeue`, `dead` or `fail`
  3. error as JSON, or an empty text for none
  4. delay in milliseconds, used by `requeue`
  5. an id of this call, new for each call, such as a random UUID. A call that is sent again keeps it
  6. JSON array of the statuses the job may have, or an empty text when a token is supplied
  7. the token, or an empty text for a job that has none. Leave it out only when the caller does not hold the job and names statuses instead
- Returns 1. Without a change: 2 if this very call was applied before, [which matters to a call sent twice](#commands-sent-twice), and 0 if there is no such job or a check failed for any other reason

See the [Redis state table](#redis-state-changes) for the three modes, token and status guards, and index changes. Only dead letter sends a `failed` event. Empty terminal error text clears the standalone error value, so an error in `_ext` can show again. No mode changes `started_at`. A call with a token keeps `completion_token`, and a call without one clears it.

### returnHeldJobs

Hands jobs back to their queue, at the places they had.

- KEYS: `active`, `priority`, job prefix, `seq`
- ARGV: 0 or 1 to add to `attempt`, then id and token of each job
- Returns the ids that were put back. A job that is not `active` under its token is left alone

### confirmJobs

Tells Redis that the caller is alive and still holds these jobs.

- KEYS: `active`, job prefix
- ARGV: id and token of each job
- Returns the ids that the caller no longer holds. Stop confirming those

### recoverJobs

Puts back the jobs of a queue whose holder is gone.

- KEYS: `active`, job prefix, `priority`, `processing`, `seq`
- ARGV: how long a job may go unconfirmed, in milliseconds
- Returns the ids that were put back

The [state table](#redis-state-changes) distinguishes stale active leases from processing entries. Recovery tries every parked id present at entry and ignores its age.

### updateJob

Changes a job, with a token only while the caller holds it.

- KEYS: job hash, prefix
- ARGV: id, token or an empty text, the new priority or an empty text, then field and value of each change, the priority included
- Returns 1, or 0 without a change if there is no such job or the caller does not hold it

### releaseOwnedLock

Gives up a lock.

- KEYS: the lock
- ARGV: the token
- Returns 1, or 0 if the lock is not held under that token

## Redis commands outside the scripts

| Purpose | Command |
|---------|---------|
| Wait for a job | `BRPOPLPUSH ready processing <seconds>` on a connection of its own, then `activateJob`. Only the `ready` list supplies a job to the blocking command, so it sees neither `priority` nor `scheduled`. While any queue waits, call [lookForJobs](#lookforjobs) about once a second for all of them, and end the wait of each queue it names. Try `claimJobs` before waiting and again after a wait without a job |
| Pause, resume, ask | `SADD`, `SREM`, `SISMEMBER` on `<p>:paused` |
| List queues | `SMEMBERS <p>:queues` |
| Read and write the [format marker](#the-format-marker) | `GET <p>:format`, and `SET <p>:format <marker> NX` if there is none |
| Read a job | `HGETALL` |
| Take a lock | `SET <p>:lock:<name> <token> NX PX <milliseconds>` |

No plugin of Exyron takes a lock.

## Intervals and limits

These must be the same in every program that shares a queue. The first three belong together: a program that confirms less often loses jobs to one that recovers by these numbers. An upgrade counts on the last one.

| What | Value |
|------|-------|
| A process confirms the jobs it holds, from claim until it completes, nacks or returns them, on every store | every 20 seconds |
| A worker recovers the jobs of its queue: `recoverJobs` on Redis, the [Recover step](#sql-state-changes) on Postgres and SQLite | every 30 seconds |
| Longest time unconfirmed that it passes | 60000 ms |
| A program reads the [format marker](#the-format-marker) of an open store again | every 20 seconds |

With timely polls, a lease becomes recoverable 60 seconds after its last confirmation and can wait up to a further 30 seconds for the next recovery pass. How long a job has run plays no part. Jobs that were claimed and wait in the process for a free slot are confirmed too. The hold ends when the process tries to store the outcome, even if that write fails. Recovery runs while the queue is paused or every worker slot is busy.

| What | Value |
|------|-------|
| A worker checks promotion for all queues | roughly once a second in its run loop, 20 at most per call, and again at once if there were 20. A blocking wait on Redis puts this off, and `lookForJobs` takes its place |
| A process with a blocking wait on Redis calls `lookForJobs` | about once a second for all its queues together, 100 at most per call, and again at once if it removed 100 |
| The scheduler plugin does the same | once a second, 100 at most |
| A worker watches for a storage pause | once a second by default |
| Length of the event stream | 500, trimmed roughly (`MAXLEN ~`) |

A pause is checked inside the scripts that claim. A worker that already holds jobs it has not started hands them back.

## Redis events

Successful completion and dead letter write an entry in `<p>:<q>:events:stream` and publish a message on `<p>:<q>:events`. A retry, a failure without a dead letter and everything else send nothing.

| | Channel, a JSON object | Stream, fields |
|---|---|---|
| Completed | `event` `"completed"`, `jobId`, `ts`, `streamId` | `event` `completed`, `jobId` |
| Dead | `event` `"failed"`, `jobId`, `error`, `ts`, `streamId` | `event` `failed`, `jobId`, `error` |

`error` is JSON inside text, and empty when there is none. `ts` is the server's time in whole seconds, as text. `streamId` is the id of the same event's entry in the stream, which has its time in it.

**The result** of a completed job is only in the `result` field of its [record](#the-redis-job-hash). A listener that wants it reads it from there. If the record is gone by then, so is the result, and the event stands without one.

**After a lost connection** a listener subscribes again and then reads the entries after the last `streamId` it has delivered. Then it sends PING on the subscribed connection: once that is answered, every message sent before the read has arrived, also one whose entry the stream had dropped by then. It delivers the entries together with the messages, each `streamId` once and in order. This counts only if the subscription held from before the read until the answer to PING; otherwise the listener reads again. Lost is only what happened without a subscription and was dropped from the stream before the read.

## Postgres and SQLite

The schemas are [`sql/postgres.sql`](sql/postgres.sql) and [`sql/sqlite.sql`](sql/sqlite.sql). Each creates what is missing and changes nothing that exists. The Postgres store needs Postgres 13 or later, where `gen_random_uuid()` is built in.

| Table | Holds |
|-------|-------|
| Jobs | One row for each job, with the fields of [the job](#the-job) as columns, and `confirmed_at` and `seq` |
| Locks | `key`, `expires_at`, `token`; in Postgres also `acquired_at` |
| Paused queues | `queue`, `paused_at` |
| [Format marker](#the-format-marker) | One row: `id`, `major`, `minor`, all INTEGER |

| Columns | Postgres | SQLite |
|---------|----------|--------|
| `id`, `queue`, `name`, `status`, `backoff`, `tenant_id`, `idempotency_key`, `workflow_id`, `step_id`, `parent_job_id`, `trace_id`, `span_id`, `cron`, `completion_token` | TEXT | TEXT |
| `priority`, `schema_version`, `max_retries`, `attempt` | INTEGER | INTEGER, which in SQLite also holds [fractions](#numbers-in-the-job-record) |
| `timeout`, `backoff_base`, `backoff_cap` | BIGINT | INTEGER, as above |
| `seq` | BIGINT, an identity column | INTEGER PRIMARY KEY, the number of the row |
| `backoff_jitter` | BOOLEAN | INTEGER, 0 or 1 |
| `payload`, `meta`, `error` | JSON | TEXT with JSON |
| `result` | TEXT with JSON | TEXT with JSON |
| `run_at`, `deadline`, `created_at`, `started_at`, `completed_at`, `confirmed_at`, and the times in the other tables | TIMESTAMPTZ | TEXT, time text |

What is not set is NULL. A `result` of JSON `null` is the text `null`.

**`confirmed_at`** counts only while a job is `active`. Every claim sets it, and the holder refreshes it every 20 seconds. Hand-back and recovery clear it. A program that claims without setting it leaves the job unrecoverable if the value is NULL, or eligible for recovery too early if the value is left over from a claim before a retry.

**`seq`** counts up with every row that is added. It orders jobs of one priority that were created in the same millisecond, and it never changes.

Postgres refuses the character U+0000 in every TEXT column, `id`, `queue` and `name` included. In `payload`, `meta`, `result` and `error` it stands as the six characters `\u0000` of the JSON text, which TEXT and JSON take, so these may hold anything.

**Setting up.** If the [format marker](#the-format-marker) names another major version, or the store has [tables of an earlier layout](#earlier-sql-layouts), nothing below is done.

- Postgres, in one `READ COMMITTED` transaction: take the advisory lock `hashtext('exyron_schema')`, read the marker, send the file as one query without parameters, and add the marker's row if there is none. `IF NOT EXISTS` does not make concurrent creation safe, so the file takes that lock itself as well. A program that creates the tables another way must take the same lock.
- SQLite: begin an `IMMEDIATE` transaction. Check for the earlier layout and read the marker, then create any missing tables and write the marker if absent. After commit, set `PRAGMA journal_mode = WAL` and `PRAGMA foreign_keys = ON`. Retry the journal mode change if SQLite refuses it because another process is opening the file.

See [SQL state changes](#sql-state-changes) for row guards, writes and transaction boundaries.

- A queue exists while it has a row. Counts are exact for every status, and a waiting retry counts as pending.
- Take a lock: delete the row of that key if it has expired, then insert one, which fails while the lock is held. Release it: delete by key and token.
- The jobs of a dead process come back by the Recover step, at the [intervals](#intervals-and-limits) that hold for every store. The crash-recovery plugin acts on the same jobs when the process starts again: it ends the claims in its write-ahead log under their tokens and counts an attempt when it requeues a job. Whichever comes first changes the row, and the other then finds no active job under that token and does nothing.

### Earlier SQL layouts

Before version 1.0 was final, the tables had no `confirmed_at` and no `seq`, and in SQLite they were called `jobs`, `locks` and `paused_queues`. Their marker, if they have one, says 1.0 too. This version neither reads nor converts them. So that no job is forgotten in them, a program looks for them when it connects, before it writes anything, and refuses the store:

- Postgres: the name `exyron_jobs` leads to a table without a column `confirmed_at`, in any schema of the search path. New tables would be made in the first schema, but until they are, programs with that search path use the one that is there.
- SQLite: there is a table `jobs` with the columns `completion_token`, `parent_job_id` and `backoff_jitter`, even if it is empty. Any other table `jobs` belongs to an application and is left alone.

Let the earlier version finish its jobs, then stop every program of that version before the first program of this version opens the store. Drop the old jobs table or use an empty store.

If the versions run together, on SQLite each uses its own jobs table and cannot see the other's jobs. Once the earlier program creates its table, the next program of this version that connects will refuse the file. On Postgres an earlier program can claim from the new table without setting `confirmed_at`, leaving the job unrecoverable or eligible for recovery too early.

## Test vectors

Three files of cases that every implementation can run. All were made by running the Node packages on real stores; `vectors.mjs` holds the inputs. To make them again: `pnpm build`, then `pnpm spec:vectors` with `REDIS_URL` and `POSTGRES_URL` naming servers that may be written to.

Jobs are written with the names of the Node fields: `maxRetries` for `max_retries`, `createdAt` for `created_at`, and so on. Times are time text. A field that is not set is absent.

**`jobs.json`**: a job, what was done with it, how it is stored, and how it reads back.

| Key | Content |
|-----|---------|
| `job` | The job before it is stored. `backoff` `custom` stands for a function |
| `steps` | What was done, on an empty store: `enqueue`; `schedule`, at `runAt`; `promote`, once `runAt` has passed; `claim`, which must hand out the job as it then reads back; `complete`, with `result` as JSON text; `retry`, `dead` and `fail`, with `reason`, and `delay` in milliseconds; `return`, with `countAttempt`; `update`, with `updates` |
| `stored.redis` | The hash, by field |
| `stored.postgres` | The row, by column, with times as time text, `payload`, `meta` and `error` as their text, and `timeout`, `backoff_base` and `backoff_cap` as numbers. `null`: Postgres refuses the job |
| `stored.sqlite` | The row, by column |
| `read` | The job that every store reads from its stored form |

What no two runs share has a fixed value in `stored` and `read`: the token is `token`, `_nack` is `call`, `seq` is 1, `started_at` and `confirmed_at` are 03:05:00, `completed_at` is 03:06:00 and the `run_at` of a delayed retry is 03:07:00, all on 2026-01-02. Caller-supplied times are compared exactly. Before normalizing a delayed retry time, check that it equals the requested delay added to a moment within the observed retry call. Compare JSON by value. Compare everything else exactly.

**`backoff.json`**: `backoff`, `attempt`, and `backoffBase` and `backoffCap` where they are set, with the `delay` before the retry, without jitter.

**`failures.json`**: `attempt`, `maxRetries`, and in `event` what happened, with the `decision`: an `outcome` of `retry`, `dead` or `fail`, the `delay` of a retry, and the `reason` that is stored as the message of the error. No `reason` means that no error is passed on. The backoff in all of them is `fixed` with a base of 5000 and no jitter.
