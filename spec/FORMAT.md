# Storage format

Version 1.0, the number in [`VERSION`](VERSION). Nothing reads that file yet.

This folder is the one place where the storage format is written and edited. Programs in different languages share a queue by following it, on Redis, Postgres or SQLite.

- [The files here](#the-files-here)
- [The job](#the-job)
- [Tokens, times, ids and numbers](#tokens-times-ids-and-numbers)
  - [Numbers in the job record](#numbers-in-the-job-record)
- [State changes](#state-changes)
  - [Redis state changes](#redis-state-changes)
  - [SQL state changes](#sql-state-changes)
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
- [Test vectors](#test-vectors)

## The files here

| Path | Holds | Edited by hand |
|------|-------|----------------|
| `src/<name>.lua` | The source of one Redis script | yes |
| `src/shared/<piece>.lua` | A piece that several scripts use | yes |
| `lua/<name>.lua` | The finished script, complete, as it is loaded into Redis | no |
| `sql/postgres.sql`, `sql/sqlite.sql` | The schemas | yes |
| `vectors/*.json` | [Test data](#test-vectors) | no |
| `build.mjs` | Makes `lua/` and the source files of the Node packages | yes |
| `vectors.mjs` | Makes `vectors/` | yes |

In `src/`, a line `-- @include <piece>` stands for the text of `src/shared/<piece>.lua`. A line that starts with `---` is a note and is left out of the finished script.

After an edit in `src/` or `sql/`, run `pnpm spec` and commit what it changes. The tests of the store packages fail while a derived file does not match its source.

Another language needs `lua/`, `sql/`, `vectors/` and this document. It loads the finished files byte for byte: Redis finds a script by the SHA-1 of its text, and a file starts with the empty line it has here.

## The job

A job has the same fields in every store. The name is that of the SQL column. On Redis some are packed, see [the job hash](#the-redis-job-hash).

| Field | Content | When it is not set |
|-------|---------|--------------------|
| `id` | Text, unique in the store | always set |
| `queue`, `name` | Text. The queue is named after the job unless the caller says otherwise | always set |
| `payload` | JSON, including `null` | Required for a readable job. Redis can store empty text if omitted. The SQL adapters refuse the insert |
| `status` | `pending`, `scheduled`, `active`, `completed`, `failed` or `dead` | always set |
| `priority` | Number. The highest leaves first; may be negative | 0 |
| `tenant_id`, `idempotency_key` | Text | absent |
| `schema_version` | [Number](#numbers-in-the-job-record), the version of the payload | absent |
| `max_retries` | **Runs allowed in total**, the first included. 3 means three runs, not three retries | 3 |
| `attempt` | The run this is, or will be. 1 for a new job | 1 |
| `backoff` | `fixed`, `linear`, `exponential`, or `custom` for a function, which cannot be stored. A reader takes `custom` and any other text as `exponential` | `exponential` |
| `backoff_base`, `backoff_cap` | Milliseconds | absent: 1000 and 300000 apply |
| `backoff_jitter` | True or false | absent: true applies |
| `timeout` | Milliseconds a handler may run. 0 means no limit | 30000 |
| `workflow_id`, `step_id`, `parent_job_id`, `trace_id`, `span_id` | Text | absent |
| `run_at` | Due time for a scheduled job or delayed retry. Its effect on claims depends on the store | absent |
| `cron` | Cron expression, text | absent |
| `deadline` | Time | absent |
| `result` | JSON. `null` is a result; no result is something else | absent |
| `error` | JSON object, see below | absent |
| `meta` | JSON object | `{}` |
| `completion_token` | The token of the last claim. It stays after the job has ended and while a retry waits | empty or null |
| `created_at` | Time | always set |
| `started_at` | Time of the last claim. It stays while a retry waits | absent |
| `completed_at` | Time of the last recorded completion. Other transitions can leave it in place | absent |

Text that is set but empty (`""`) is kept and differs from text that is not set.

**`error`** has `message` (text) and `retryable` (true or false), and may have `code`, `category` (`transient`, `validation`, `rate-limit`, `fatal` or `unknown`) and `stack`, all text. A failed run stores only `message`, which is the reason, and `retryable`, which is true when the job goes back to its queue and false when it does not. The other keys appear only when a caller stores an error of its own, with the job or by an update.

A result is written only when there is one. A completion without a result leaves whatever result the job had. When a new job is stored with `null` as its result or error, neither is written.

## Tokens, times, ids and numbers

| Thing | Rule |
|-------|------|
| Completion token | Nonempty text generated when an entry is claimed. Two entries for the same Redis id claimed in one call can get the same token. Keep it as it came, compare it whole and never take it apart. The Redis scripts make `<id>:<seconds><microseconds>` from the server clock, with the microseconds unpadded. When `activateJob` claims the id parked by a blocking wait, it uses the supplied `<id>:<uuid>` token instead. The SQL stores use a random UUID |
| Lock token | Text that is not empty, new for each acquisition. Node uses a random UUID |
| Job id | Text that is not empty, of any other form. The core makes [ULIDs](https://github.com/ulid/spec). Other parts make other ids (`<base 36 time>-<random>`, `compensation-<workflow>-<step>`, `fused-<time>-<random>`). Do not validate an id as a ULID and do not sort by it. An id may contain colons |
| Time text | UTC with exactly three decimals: `2026-01-02T03:04:05.678Z`. SQLite compares times as text, so a missing zero breaks the order |
| Time in milliseconds | Digits since 1970. Used in the Redis field `run_at` and in the scores of `active`, `dead` and `scheduled` |
| Time in seconds | Digits. Only `ts` in the messages on the Redis channel |
| Arrival number | 19 digits with zeros in front, so that text order is number order. Taken from a counter in Redis |
| Whole numbers, priority | See [numbers in the job record](#numbers-in-the-job-record) |
| Numbers in JSON | Node reads them as 64-bit floating point, so whole numbers are exact up to 2^53 - 1. Send larger ones as text |
| JSON text | UTF-8. Key order and spacing carry no meaning: Postgres changes both in `payload` and `meta` |

Which clock writes a time matters when machines disagree:

| Clock | Times |
|-------|-------|
| The program | `created_at`, `started_at`, `completed_at`, `run_at`, the score of `dead`, the cutoff for promotion, the SQLite claim time and `paused_at`, and the SQL lock expiration |
| The Redis server | The score of `active`, script-generated claim tokens, the age that recovery checks, `ts` and the expiry of Redis locks |
| The Postgres server | The check in a claim that `run_at` has passed, `paused_at` and `acquired_at` |

### Numbers in the job record

- Whole numbers are the only values that all three stores take. Redis and SQLite also take a fraction, and a fractional `priority` orders jobs there; Postgres refuses it. A program that writes jobs for more than one kind of store should use whole numbers. In Postgres the largest is 2147483647, which is about 24.8 days in milliseconds.
- A reader accepts everything that the table says a store can give back.

What happens to a fraction:

| Field | Redis | SQLite | Postgres |
|-------|-------|--------|----------|
| `priority` | Kept and given back | Kept and given back | Refused |
| `attempt` | Kept, and read as a whole number | Kept and given back | Refused |
| `max_retries` | Kept, and read as a whole number | Kept and given back | Refused |
| `schema_version` | Kept and given back | Kept and given back | Refused |
| `timeout` | Kept and given back | Kept and given back | Refused |
| `backoff_base` | Kept and given back | Kept and given back | Refused |
| `backoff_cap` | Kept and given back | Kept and given back | Refused |

Node reads the stored text with `parseInt` in base 10, which stops at the first character that is not a digit. 2.5 reads as 2. A number that JavaScript writes with an exponent reads as the digits before it: `1e-7` and `1e21` both read as 1. The record keeps it: a retry on Redis turns an `attempt` of 1.5 into 2.5, which is read as 2. On Redis, a hand-back that counts an attempt fails for a record with a fractional `attempt`, and the job stays `active`. The delay before a retry is computed from these fields and then [rounded](#retries).

## State changes

### Redis state changes

The table names job indexes. Queue registration and events are described under [Redis keys](#redis-keys) and [Redis events](#redis-events). A key used by a Redis command must have the type that command expects. An absent key is allowed by the type prechecks. The checks column calls out explicit preflight type checks as well as the conditions for acting. A failed command can leave earlier writes in place. See [known format faults](#known-format-faults) for entries that can outlive a transition.

In the table, **arrive** means assign a new `_arrival` from the queue's `seq`, then add the id to `ready` at priority 0 or the arrival and id to `priority` otherwise. When cleaning a previous ready entry, the scripts require an old arrival number, status `pending` and no old delayed member. They try the old arrival and id in `priority` first, then remove all occurrences of the id in `ready` if no priority member was removed. **Put back** means set `pending`, clear `started_at` and `completion_token` to empty, keep `_arrival` or allocate one if absent, and add to `priority` for any priority. The helper requires the hash to have some status. **Claim fields** are `status = active`, the caller's `started_at` and the new token. **Completion fields** are `status = completed`, the caller's `completed_at` and a nonempty result argument when given.

| Script | Checks before it acts | Job record writes | Adds to | Removes from | Entries it can leave behind |
|--------|-----------------------|-------------------|---------|--------------|-----------------------------|
| [enqueueJob](#enqueuejob) | On replacement, reads the old hash and checks both supplied waiting key types and the old queue's dead key type if the old status is `dead`. On insert, checks the chosen waiting key type. No token, pause or queue match check | Writes supplied fields, including supplied status, and arrives. Clears an old `_scheduled_member` | `ready` or `priority` in the supplied queue | Recorded old delayed member, old `dead` entry when replacing a dead record, and eligible old waiting entry in the supplied queue | Old waiting entry in another queue or one ineligible for cleanup. Old `active` and `processing` entries, and an old `dead` member if the old hash no longer says `dead` |
| [enqueueJobs](#enqueuejobs) | Checks both supplied waiting key types before reserving arrivals. Checks each job key is absent or a hash and each applicable old dead key is absent or a sorted set. No token, pause or queue match check | Writes supplied fields and consecutive arrivals, clears old delayed pointers as in `enqueueJob` | `ready` or `priority` in the supplied queue | Same as `enqueueJob` | Same as `enqueueJob`, including stale `dead` members. A refused item leaves its indexes alone and uses up its arrival number |
| [scheduleJob](#schedulejob) | Reads previous hash fields and checks old dead key type if replacing a dead record. No token, pause or queue match check | Writes supplied fields (Node supplies `scheduled`), millisecond `run_at` and new `_scheduled_member` from `scheduled-seq` | `scheduled` | Previous delayed member if recorded, otherwise eligible waiting entry in the old queue. Also removes old `dead` entry if replacing a dead record | Old `active`, `processing` and waiting entries that the cleanup missed, and an old `dead` member if the old hash no longer says `dead` |
| [promoteJobs](#promotejobs) | Takes delayed scores at most the supplied cutoff, up to the limit. Requires a stored queue to move a member and checks that queue's two waiting key types. No status, token, pause or member-pointer match check | Arrives, sets `pending` and deletes `_scheduled_member`. Keeps `run_at` | `ready` or `priority` in the hash's queue | Each selected delayed member, even if its hash has no queue. Also attempts eligible previous waiting cleanup in the hash's queue | Old `dead`, `active`, `processing` or unrecognized waiting entries can survive. A stale delayed member can requeue a terminal job |
| [claimJobs](#claimjobs) | Checks the supplied queue is unpaused and the selected hash has an `id`. Checks neither its queue, status, token nor `run_at` | Claim fields | `active` in the supplied queue | Selected `ready` or `priority` entry, and unusable candidates encountered on the way | Any other entry for the id, including in another queue or in `scheduled` |
| [activateJob](#activatejob) | Checks parked id is in `processing`. If its arrival is missing, checks the hash exists. Checks supplied queue pause and whether `priority` should go first. A competing priority hash must have an `id`, and that branch prechecks the active key type. No stored queue, claim status, token or due-time check | Claim fields on the parked job or winning priority job. If paused or a priority job wins, puts back the parked hash if it has a status | `active` for the job claimed, `priority` for a parked job put back | Parked id from `processing` on handling it, including a missing hash. Consumes winning or unusable priority members | Other entries for either id. A failed put-back or a claim error before processing removal can leave the parked id in `processing` |
| [ackJob](#ackjob) | Requires stored queue. A nonempty token must match, with no status check. An empty token bypasses the token guard. No pause check. Active and stream commands require their respective key types | Completion fields | No job index on success | `active` in the stored queue | Ready, priority, processing, delayed and dead entries are untouched. On a thrown error it tries to restore a missing active lease if the hash still says `active` |
| [ackAndClaim](#ackandclaim) | Same completion guard as `ackJob`. Checks destination pause before claiming. A ready candidate needs a nonempty hash, a priority candidate an `id` field. No claim status, token, queue match or due-time check | Completion fields, and claim fields if there is a next job. If it is the same id in the same queue, it ends as `active` under the new token | `active` in the destination queue when claiming | Old `active` in the completed hash's queue, except when keeping the lease for a same-id, same-queue claim. Removes the chosen waiting entry and drops unusable candidates | As in `ackJob`, except entries consumed by the claim. On completion failure it restores a popped ready id, leaves a selected priority member in place and tries to undo the provisional claim. This can remove a pre-existing lease while leaving its holder running |
| [nackJob](#nackjob) | Requires stored queue. With a token, requires nonempty token and `active` under that token. With the token omitted, no token or active-status guard. A supplied status list must match in all modes. No pause check. Prechecks active key type, dead key when entering or leaving dead, and stream for `dead`. Delayed retry checks delayed keys and any eligible old waiting keys. Immediate retry checks queue counter and waiting keys, and the delayed set if an old member is recorded | `dead` or `fail`: sets terminal status and writes error even if empty. `requeue`: sets `pending`, increments attempt (from 1 if absent), writes nonempty error, and either stores due time and new delayed pointer or clears due time and old delayed pointer and arrives | `dead` for dead letter, `scheduled` for positive retry delay, otherwise `ready` or `priority` for immediate retry. None for `fail` | `active` in the stored queue in all modes. Old `dead` on retry or fail from `dead`. On retry, replaces or removes the recorded old delayed member and cleans eligible waiting entries | Terminal modes leave waiting and delayed entries intact. Retries can miss old waiting entries. All modes leave `processing` alone |
| [returnHeldJobs](#returnheldjobs) | Requires `active` and exact token for each id. Checks active key type before returning a match and priority key type before incrementing an attempt. No stored queue or pause check | Puts back and adds the supplied attempt increment if nonzero | `priority` | `active` in supplied queue | Any other entry for the id is untouched. Nonmatching leases are untouched |
| [confirmJobs](#confirmjobs) | Requires `active` and exact token for each id. No stored queue or pause check | Nothing | Adds or refreshes id in supplied `active`, using Redis time | Nothing | Nonmatching leases are untouched. The script reports those ids |
| [recoverJobs](#recoverjobs) | Uses Redis time to select old `active` scores. Active candidates must still have status `active` to be put back. Tries every `processing` id present at entry, requiring a status to put it back. No token, stored queue or pause check | Puts back recoverable hashes with no attempt increment | `priority` for recovered ids | `processing` heads on success or a missing status. Stale `active` members after successful read and, where applicable, successful put-back | Processing errors rotate the id to the tail. Read or put-back errors leave stale active members. Other indexes are untouched |
| [updateHeldJob](#updateheldjob) | Requires `active` and exact token. No stored queue or pause check | Writes supplied field/value pairs | Nothing | Nothing | All entries, even if updates change status or priority |
| [releaseOwnedLock](#releaseownedlock) | Reads a string lock and compares its value to the supplied token | Nothing | Nothing | Nothing from job indexes. Deletes the lock key on match | A lock with a different token stays |

### SQL state changes

These rules apply to both Postgres and SQLite. An update by id must check its conditions in the same atomic operation as its write. For claim and promotion, the Postgres adapter selects with `FOR UPDATE SKIP LOCKED` and updates in the same transaction. SQLite selects and updates in one transaction. An equivalent implementation must prevent a stale selection from overwriting a competing transition.

| Step | Condition | Writes | What must be atomic |
|------|-----------|--------|---------------------|
| Add | Id must be new. Ordinary enqueue uses the supplied status. The job constructor supplies `scheduled` for a future time and `pending` otherwise | Whole row, with NULL completion token. Explicit scheduling forces `scheduled` and sets `run_at` | Uniqueness check and insert. Bulk add uses one transaction |
| Claim | Queue matches and is unpaused. Status `pending`, with `run_at` NULL or at most the claim time. Select by `priority DESC, created_at ASC` up to the limit | `active`, caller's `started_at`, new UUID token | Pause check, selection and claim writes in one transaction |
| Complete | By id. A nonempty supplied token must match. No status predicate | `completed`, caller's `completed_at`, and result if supplied | Token check when applicable and update |
| Fail, retry mode | By id. If token is supplied, requires `active` and a match. If allowed statuses are supplied, must match one | `pending`, increments `attempt`, `run_at` is caller time plus delay or NULL without a delay. Replaces error only when a reason was supplied | Guards, increment and update |
| Fail, dead-letter mode | Same guards as retry | `dead`, error JSON from reason or NULL | Guards and update |
| Fail, terminal mode | Same guards as retry. Purge uses the allowed status `dead` and omits the token | `failed`, error JSON from reason or NULL | Guards and update |
| Put back | By id, status `active` and matching token | `pending`, clears `started_at` and token to NULL, optionally increments `attempt`. Keeps `run_at` | Guard and update for each job. Postgres uses one batch update, SQLite one transaction |
| Promote | Status `scheduled` with `run_at` at most the caller's cutoff. Select by ascending `run_at` up to the limit, including paused queues | `pending`. Keeps `run_at` | Selection and update in one transaction |
| Replay | By id, from allowed source statuses (`dead` or `failed` according to the caller), with no token | Retry without delay or reason. Sets `pending`, increments attempt and clears `run_at`, keeping the old error | Source status check, increment and update |
| Update | By id. If a token is supplied, requires `active` and matching token | Supplied `status`, `priority`, `attempt`, `result`, `error` and `meta` | Guard and write. SQL adapters run a group of atomic operations in one transaction |

During a pause or shutdown, hand-back counts an attempt only when the handler was still running when shutdown reached its limit.

A replayed job keeps counting. A job that died on run 3 of 3 becomes attempt 4, so it runs once more and dies again if that run fails.

### Known format faults

A later format version will close these faults. Callers must avoid relying on them.

- **Redis can run a job before its due time.** Ordinary enqueue puts a job with a future `run_at` in a ready index even though its hash says `scheduled`. Only explicit scheduling and a positive retry delay add it to the delayed set. Redis claims read the ready indexes without a due-time guard. After a failed handler with a retry delay over one second, `processNext` immediately asks for one promotion with a cutoff of caller time plus the delay plus 100 ms. This can promote any delayed member due by that cutoff, including jobs stored as `scheduled`, before its actual due time. SQL claims still apply their own time guard after promotion.
- **Redis can retain entries across replacement.** Enqueueing an existing id in another queue can leave the old waiting entry, and the waiting cleanup can also miss a ready entry whose hash says `scheduled`. Both queues can claim from the same hash because Redis claims check neither stored status nor stored queue. Replacement does not clear old `active` or `processing` entries, and old standalone hash fields can override newly supplied packed values.
- **Redis duplicate entries can share a claim token.** Enqueueing the same future-dated id twice in one queue can retain both ready entries because the old hash says `scheduled`. A single `claimJobs` call can claim both entries. It reads Redis time once per call and derives both tokens from that time and the same id.
- **Redis can remove a pre-existing lease on failed completion.** If `ackAndClaim` picks a duplicate waiting entry for a different job that is already active, it refreshes that job's existing lease. If the completion fails, for example because its event stream has the wrong type, rollback deletes that lease and leaves the waiting entry available. The hash still says `active`, and the next claim can take the job while its holder is still running.
- **All three stores accept an old completion token during a retry wait.** A retry keeps its previous token. Completion with that token can succeed while the job waits because the completion guard compares the token without checking status. On Redis the waiting entry can be claimed again, after promotion if the retry is delayed. In Postgres and SQLite the job stays `completed` and the retry never runs.
- **Redis can retain entries across terminal changes.** Completing, failing or dead-lettering a waiting job without a token can leave its `ready` or `priority` entry claimable, so it can be handed out again. Completion, dead letter and terminal failure leave any delayed member intact. For example, tokenless terminal failure of a scheduled job writes `failed`, and later promotion sees the due member and the hash's queue, writes `pending` and makes the job claimable again. Promotion does not check the stored status. A dead-lettered job can also remain indexed in `dead` after this promotion.
- **Redis hash updates can disagree with indexes.** A direct update of status or priority only writes the hash. It leaves the member and score in the existing indexes.
- **Redis tokenless updates can create incomplete records.** An update to a missing job uses `HSET` and creates a hash with just the supplied fields, without creating a queue entry.
- On Redis a job with an empty id can be stored, but the Node adapter skips it after the claim. The job stays `active`, recovery puts it back, and the next claim does the same. Postgres and SQLite hand such a job out. The library itself always sets an id.
- **Redis can lose a whole claim reply to a malformed payload.** Adding a job without a payload stores an empty payload string on Redis. The adapter cannot read that string as JSON and rejects the entire claim batch after the script has already recorded its claims. The same applies to any other invalid JSON payload. A hash with the payload field physically absent is read as JSON `null`. The valid jobs that stand before the broken one in the same claim never reach the worker. They stay `active`, and the program keeps renewing their leases while it is connected, so recovery takes them only after it has disconnected. The Postgres and SQLite adapters refuse to add a job with an omitted payload.
- **Redis key names can collide.** A queue named `job` or `lock` can share a key with a job or lock. For example, `<p>:job:ready` is both the ready list for queue `job` and the hash key for job id `ready`.

## Retries

A handler failure is retried or dead-lettered. Status `failed` is used when a remote worker refuses a job, when crash recovery is configured to fail it, or when a dead job is purged.

After a handler fails:

1. **Category.** If the error has a text field `category`, that is the category. Otherwise the message decides, ignoring case, by the first rule that matches: `timeout`, `econnrefused` or `econnreset` in it means `transient`; `validation` or `invalid` means `validation`; `rate limit` means `rate-limit`. Anything else is `unknown`.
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
| `<p>:job:<id>` | hash | One [job](#the-redis-job-hash). Never expires | See [Redis state changes](#redis-state-changes) and [commands outside the scripts](#redis-commands-outside-the-scripts) |
| `<p>:<q>:ready` | list | Ids of the waiting jobs that arrived with priority 0. New ones enter at the left, the next to leave is at the right | In: `enqueueJob`, `enqueueJobs`, `nackJob`, `promoteJobs`. Out: `claimJobs`, `ackAndClaim`, `BRPOPLPUSH` and the cleanup paths in the [state table](#redis-state-changes) |
| `<p>:<q>:priority` | sorted set | Waiting jobs with another priority, and jobs handed back, whatever their priority. Score: the priority, negated. Member: arrival number, `:`, id | In: `enqueueJob`, `enqueueJobs`, `nackJob`, `promoteJobs`, `returnHeldJobs`, `recoverJobs`, `activateJob`. Out: `claimJobs`, `ackAndClaim`, `activateJob` and the cleanup paths in the [state table](#redis-state-changes) |
| `<p>:<q>:seq` | string | Counter of arrival numbers for both of the above | `enqueueJob`, `enqueueJobs`, `nackJob`, `promoteJobs`; the scripts that put a job back use it only for a record without an arrival number |
| `<p>:<q>:active` | sorted set | Ids of the jobs handed out. Score: when their holder last confirmed them | In: `claimJobs`, `activateJob`, `ackAndClaim`, `confirmJobs`, and `ackJob` when it restores a lease after an error. Out: `ackJob`, `ackAndClaim`, `nackJob`, `returnHeldJobs`, `recoverJobs` |
| `<p>:<q>:processing` | list | Ids that a blocking wait took and that are not activated yet | In: `BRPOPLPUSH`. Out: `activateJob`, `recoverJobs` |
| `<p>:<q>:dead` | sorted set | Ids of the dead jobs. Score: when they died | In: `nackJob`. Out: `nackJob`, and `enqueueJob`, `enqueueJobs` and `scheduleJob` when they store a job under the id of a dead one |
| `<p>:<q>:events` | channel | [Messages](#redis-events) about jobs that completed or died | `ackJob`, `ackAndClaim`, `nackJob` |
| `<p>:<q>:events:stream` | stream | About the last 500 of them | `ackJob`, `ackAndClaim`, `nackJob` |
| `<p>:scheduled` | sorted set | Delayed jobs of **all** queues, delayed retries included. Score: the due time. Member: arrival number, `:`, id | In: `scheduleJob`, `nackJob`. Out: `promoteJobs`, replacement on enqueue or schedule, and retry with recorded delayed member |
| `<p>:scheduled-seq` | string | Counter of the arrival numbers in `scheduled` | `scheduleJob`, `nackJob` |
| `<p>:paused` | set | Names of the paused queues | `SADD`, `SREM` |
| `<p>:queues` | set | Names of the queues that have held a job. No name is ever removed | `enqueueJob`, `enqueueJobs`, `scheduleJob` |
| `<p>:lock:<name>` | string that expires | The token of the lock's holder | `SET NX PX`, `releaseOwnedLock` |

The scripts build the names of some of these keys themselves, from a prefix or from the `queue` field of a job, and some take a prefix in `KEYS`. Redis Cluster is therefore not supported.

The [Redis state table](#redis-state-changes) defines index membership by operation. The [known format faults](#known-format-faults) describe key collisions and stale entries.

**`<p>:queues`.** `enqueueJob` and `enqueueJobs` add the name when the queue's counter `seq` leaves 0. If that fails, they set the counter back so that the next call tries again. `scheduleJob` adds the name its caller passes: pass it until one call for that queue has succeeded, and an empty text from then on. A store that was filled before this set existed lists a queue once a job is scheduled into it, or once its name is added by hand.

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

An update may also set `status`, `priority` and `attempt`, which are fields of their own anyway.

`_scheduled_member` is the job's member in `<p>:scheduled`. It records the member allocated on explicit scheduling or delayed retry. Promotion, a retry without a delay and an ordinary add under the same id delete it.

Three rules for readers:

- `run_at` holds milliseconds when it is all digits, and time text otherwise.
- A field that is missing has the default from [the job](#the-job).
- The Node package also reads a hash without `_ext`, with each of the packed fields as a field of its own. Nothing writes that form, and a new implementation can leave it out.

Storing an existing id overwrites supplied hash fields and handles the delayed pointer as described in the [Redis state table](#redis-state-changes). Standalone fields left from the old job still follow the precedence rules above.

## Order on Redis

A claim takes the job with the highest priority, and within one priority the one with the lowest arrival number. Two structures hold the waiting jobs, so it compares the first member of `priority` with the right end of `ready`, which counts as priority 0:

- Score below 0: the member goes first.
- Score above 0: the job in `ready` goes first.
- Score 0: the lower `_arrival` goes first. A job in `ready` without the field goes first.

The claim paths discard missing candidates. The [state table](#redis-state-changes) gives the candidate check for each path.

Each enqueue, retry without a delay and promotion gives a job a new arrival number, behind the jobs that wait. A job that is handed back or recovered keeps its number if it has one, or gets a new one otherwise. That is why it goes into `priority` even with priority 0. Delayed jobs that are due at the same time are promoted in the order in which they were scheduled.

## Redis scripts

14 scripts, for Redis 6.0.6 or later. "Prefix" is `<p>:` and "job prefix" is `<p>:job:`; other names stand for the keys above. `KEYS` and `ARGV` are in order, and arguments are text.

A wrong key type can produce a `WRONGTYPE` error, a per-item refusal in bulk enqueue or a deferred recovery attempt. The [state table](#redis-state-changes) identifies the explicit checks. Redis does not roll back writes already made by a script that errors.

**Job data.** Three scripts return a claimed job as `id, token, data`. `data` is a JSON array of field names and values in turn: the hash as it was, followed by the new `status`, `started_at` and `completion_token`. A name can be in it twice, and the last one wins.

### enqueueJob

Stores one job with its supplied status and adds it to a waiting index. The ordinary add call can supply `scheduled` when `run_at` is in the future. See [known format faults](#known-format-faults).

- KEYS: job hash, `seq`, `ready`, `priority`, `scheduled`, `queues`, prefix
- ARGV: id, priority, then field and value of each hash field except `_arrival`
- Returns 1

Replacement follows the cleanup rules in the [Redis state table](#redis-state-changes).

### enqueueJobs

Stores jobs of one queue in one call. Node sends at most 512 in a call.

- KEYS: job prefix, `seq`, `ready`, `priority`, `scheduled`, `queues`, prefix
- ARGV: number of fields, the field names, then for each job: id, priority and the values in the order of the names
- Returns id and message, in turn, for each job that could not be stored; empty if all were

All jobs get consecutive arrival numbers in the order given. A job that is refused, because its key is not a hash or the dead set it is in is not a sorted set, uses up its number and does not stop the others. Replacement follows the same index cleanup rules as `enqueueJob`.

### scheduleJob

Stores one delayed job.

- KEYS: job hash, `scheduled`, `scheduled-seq`, prefix, `queues`
- ARGV: due time in milliseconds, id, the queue's name or an empty text, then field and value of each hash field. The adapter supplies status `scheduled` and includes the same due time as time text in `_ext`
- Returns 1

### promoteJobs

Moves delayed jobs that are due to the end of their queues, in the order of their due times.

- KEYS: `scheduled`, job prefix, prefix
- ARGV: the cutoff in milliseconds, which is normally now, and the most to move
- Returns the ids that were moved

It serves all queues at once, including paused queues, following the score and hash checks in the [Redis state table](#redis-state-changes).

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
- Returns 1, or 0 if the token does not match or there is no such job

It removes the active entry, adds to the stream, writes the completion and publishes. Its error path attempts to restore a missing active lease as described in the [state table](#redis-state-changes).

### ackAndClaim

Completes a job and claims the next one, which may be from another queue.

- KEYS: job hash, prefix, then of the queue to claim from: `ready`, `active`; then job prefix, `priority` of that queue, `paused`
- ARGV: token or an empty text, `completed_at`, id, result as JSON or an empty text, name of the queue to claim from
- Returns `{0}` if the completion was refused, `{1}` if there is no next job or its queue is paused, and otherwise `{1, id, token, data}`

The [state table](#redis-state-changes) describes the lease it keeps for a same-job claim and the restoration it attempts on error.

### nackJob

Ends a claim without completing the job. Also replays and purges.

- KEYS: job hash, prefix
- ARGV:
  1. id
  2. mode: `requeue`, `dead` or `fail`
  3. error as JSON, or an empty text for none
  4. delay in milliseconds, used by `requeue`
  5. now in milliseconds
  6. JSON array of the statuses the job may have, or an empty text for any
  7. the token. Leave it out when there is none
- Returns 1, or 0 without a change if there is no such job or a check failed

See the [Redis state table](#redis-state-changes) for the three modes, token and status guards, and index changes. Only dead letter sends a `failed` event. Empty terminal error text clears the standalone error value, so an error in `_ext` can show again. No mode changes `started_at` or `completion_token`.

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

### updateHeldJob

Changes a job while the caller holds it.

- KEYS: job hash
- ARGV: token, then field and value of each change
- Returns nothing, whether it applied or not

### releaseOwnedLock

Gives up a lock.

- KEYS: the lock
- ARGV: the token
- Returns 1, or 0 if the lock is not held under that token

## Redis commands outside the scripts

| Purpose | Command |
|---------|---------|
| Wait for a job | `BRPOPLPUSH ready processing <seconds>` on a connection of its own, then `activateJob`. Only the `ready` list supplies a job to the blocking command. Try `claimJobs` before waiting and again after a timeout |
| Pause, resume, ask | `SADD`, `SREM`, `SISMEMBER` on `<p>:paused` |
| List queues | `SMEMBERS <p>:queues` |
| Read a job | `HGETALL` |
| Update a job without a token | `HSET` with the changed fields. It does not check that the job exists |
| Take a lock | `SET <p>:lock:<name> <token> NX PX <milliseconds>` |

The scheduler plugin elects the process that repeats cron jobs with the lock `exyron:cron-leader`, so its key is `<p>:lock:exyron:cron-leader`. It lasts 60 seconds unless set otherwise.

## Intervals and limits

The first three belong together and must be the same in every program that shares a queue. A program that confirms less often loses jobs to one that recovers by these numbers.

| What | Value |
|------|-------|
| A process confirms the jobs it holds, from claim until it completes, nacks or returns them | every 20 seconds |
| A worker calls `recoverJobs` for its queue | every 30 seconds |
| Longest time unconfirmed that it passes | 60000 ms |

With timely polls, a lease becomes recoverable 60 seconds after its last confirmation and can wait up to a further 30 seconds for the next recovery pass. How long a job has run plays no part. Jobs that were claimed and wait in the process for a free slot are confirmed too.

| What | Value |
|------|-------|
| A worker checks promotion for all queues | roughly once a second in its run loop, 20 at most per call. A blocking wait puts it off, by up to 5 seconds unless set otherwise |
| The scheduler plugin does the same | once a second, 100 at most |
| A worker watches for a storage pause | once a second by default |
| Length of the event stream | 500, trimmed roughly (`MAXLEN ~`) |

A pause is checked inside the scripts that claim. A worker that already holds jobs it has not started hands them back.

## Redis events

Successful completion and dead letter write an entry in `<p>:<q>:events:stream` and publish a message on `<p>:<q>:events`. A retry, a failure without a dead letter and everything else send nothing.

| | Channel, a JSON object | Stream, fields |
|---|---|---|
| Completed | `event` `"completed"`, `jobId`, `result`, `ts` | `event` `completed`, `jobId`, `result` |
| Dead | `event` `"failed"`, `jobId`, `error`, `ts` | `event` `failed`, `jobId`, `error` |

`result` and `error` are JSON inside text, and empty when there is none. A completion without a result repeats the one in the record's `result` field, if any. `ts` is the server's time in whole seconds, as text. An entry in the stream has its time in its id.

## Postgres and SQLite

The schemas are [`sql/postgres.sql`](sql/postgres.sql) and [`sql/sqlite.sql`](sql/sqlite.sql). Each creates what is missing and changes nothing that exists.

| Table | Postgres | SQLite | Holds |
|-------|----------|--------|-------|
| Jobs | `exyron_jobs` | `jobs` | One row for each job, with the fields of [the job](#the-job) as columns |
| Locks | `exyron_locks` | `locks` | `key`, `expires_at`, `token`; in Postgres also `acquired_at` |
| Paused queues | `exyron_paused_queues` | `paused_queues` | `queue`, `paused_at` |

| Columns | Postgres | SQLite |
|---------|----------|--------|
| `id`, `queue`, `name`, `status`, `backoff`, `tenant_id`, `idempotency_key`, `workflow_id`, `step_id`, `parent_job_id`, `trace_id`, `span_id`, `cron`, `completion_token` | TEXT | TEXT |
| `priority`, `schema_version`, `max_retries`, `attempt`, `backoff_base`, `backoff_cap`, `timeout` | INTEGER | INTEGER, which in SQLite also holds [fractions](#numbers-in-the-job-record) |
| `backoff_jitter` | BOOLEAN | INTEGER, 0 or 1 |
| `payload`, `meta` | JSONB | TEXT with JSON |
| `result` | TEXT with JSON | TEXT with JSON |
| `error` | JSON | TEXT with JSON |
| `run_at`, `deadline`, `created_at`, `started_at`, `completed_at`, and the times in the other tables | TIMESTAMPTZ | TEXT, time text |

What is not set is NULL. A `result` of JSON `null` is the text `null`.

JSONB refuses the character U+0000, so Postgres refuses such a `payload` or `meta`. `result` and `error` are not JSONB for that reason: a handler may return or throw anything.

**Setting up.**

- Postgres: send the file as one query without parameters. `IF NOT EXISTS` does not make concurrent creation safe, so the file starts by taking the advisory lock `hashtext('exyron_schema')`, which ends with the transaction around that query. A program that creates the tables another way must take the same lock.
- SQLite: `PRAGMA journal_mode = WAL` and `PRAGMA foreign_keys = ON`, then the file.

See [SQL state changes](#sql-state-changes) for row guards, writes and transaction boundaries.

- Two jobs of one priority that were created in the same millisecond have no fixed order.
- A queue exists while it has a row. Counts are exact for every status, and a waiting retry counts as pending.
- Take a lock: delete the row of that key if it has expired, then insert one, which fails while the lock is held. Release it: delete by key and token.
- No SQL column records when a job was last confirmed. SQL storage alone leaves a dead process’s jobs `active`. On restart, the crash-recovery plugin can recover the process’s own active jobs from its write-ahead log using their logged tokens. It requeues them by default and can be configured to fail or dead-letter them.

## Test vectors

Three files of cases that every implementation can run. All were made by running the Node packages on real stores; `vectors.mjs` holds the inputs. To make them again: `pnpm build`, then `pnpm spec:vectors` with `REDIS_URL` and `POSTGRES_URL` naming servers that may be written to.

Jobs are written with the names of the Node fields: `maxRetries` for `max_retries`, `createdAt` for `created_at`, and so on. Times are time text. A field that is not set is absent.

**`jobs.json`**: a job, what was done with it, how it is stored, and how it reads back.

| Key | Content |
|-----|---------|
| `job` | The job before it is stored. `backoff` `custom` stands for a function |
| `steps` | What was done, on an empty store: `enqueue`; `schedule`, at `runAt`; `promote`, at `runAt`; `claim`; `complete`, with `result` as JSON text; `retry`, `dead` and `fail`, with `reason`, and `delay` in milliseconds; `return`, with `countAttempt`; `update`, with `updates` |
| `stored.redis` | The hash, by field |
| `stored.postgres` | The row, by column, with times as time text and `payload`, `meta` and `error` as Postgres prints them. `null`: Postgres refuses the job |
| `stored.sqlite` | The row, by column |
| `read` | The job that every store reads from its stored form |

What no two runs share has a fixed value in `stored` and `read`: the token is `token`, `started_at` is 03:05:00, `completed_at` is 03:06:00 and the `run_at` of a delayed retry is 03:07:00, all on 2026-01-02. Caller-supplied times are compared exactly. Before normalizing a delayed retry time, check that it equals the requested delay added to a moment within the observed retry call. Compare JSON by value. Compare everything else exactly.

**`backoff.json`**: `backoff`, `attempt`, and `backoffBase` and `backoffCap` where they are set, with the `delay` before the retry, without jitter.

**`failures.json`**: `attempt`, `maxRetries`, and in `event` what happened, with the `decision`: an `outcome` of `retry`, `dead` or `fail`, the `delay` of a retry, and the `reason` that is stored as the message of the error. No `reason` means that no error is passed on. The backoff in all of them is `fixed` with a base of 5000 and no jitter.
