
SELECT pg_advisory_xact_lock(hashtext('exyron_schema'));

CREATE TABLE IF NOT EXISTS exyron_jobs (
  id TEXT PRIMARY KEY,
  queue TEXT NOT NULL,
  name TEXT NOT NULL,
  -- JSON keeps the text as it was sent. JSONB would refuse the escape \u0000.
  payload JSON NOT NULL DEFAULT '{}',
  status TEXT NOT NULL DEFAULT 'pending',
  priority INTEGER NOT NULL DEFAULT 0,
  tenant_id TEXT,
  idempotency_key TEXT,
  schema_version INTEGER,
  max_retries INTEGER NOT NULL DEFAULT 3,
  attempt INTEGER NOT NULL DEFAULT 1,
  backoff TEXT NOT NULL DEFAULT 'exponential',
  backoff_base BIGINT,
  backoff_cap BIGINT,
  backoff_jitter BOOLEAN,
  timeout BIGINT NOT NULL DEFAULT 30000,
  workflow_id TEXT,
  step_id TEXT,
  parent_job_id TEXT,
  trace_id TEXT,
  span_id TEXT,
  run_at TIMESTAMPTZ,
  cron TEXT,
  deadline TIMESTAMPTZ,
  -- Kept as text, so that a result of null differs from no result
  result TEXT,
  error JSON,
  meta JSON NOT NULL DEFAULT '{}',
  completion_token TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  started_at TIMESTAMPTZ,
  completed_at TIMESTAMPTZ,
  -- When the holder of an active job last said that it still has it
  confirmed_at TIMESTAMPTZ,
  -- The order of jobs that were created in the same millisecond
  seq BIGINT GENERATED ALWAYS AS IDENTITY
);

CREATE INDEX IF NOT EXISTS idx_exyron_jobs_dequeue
  ON exyron_jobs (queue, status, priority DESC, created_at ASC, seq ASC);

CREATE INDEX IF NOT EXISTS idx_exyron_jobs_scheduled
  ON exyron_jobs (run_at)
  WHERE status = 'scheduled';

CREATE INDEX IF NOT EXISTS idx_exyron_jobs_tenant
  ON exyron_jobs (tenant_id, queue, status);

CREATE INDEX IF NOT EXISTS idx_exyron_jobs_idempotency
  ON exyron_jobs (idempotency_key)
  WHERE idempotency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_exyron_jobs_workflow
  ON exyron_jobs (workflow_id)
  WHERE workflow_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_exyron_jobs_status
  ON exyron_jobs (status);

CREATE TABLE IF NOT EXISTS exyron_locks (
  key TEXT PRIMARY KEY,
  expires_at TIMESTAMPTZ NOT NULL,
  acquired_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  token TEXT
);

CREATE TABLE IF NOT EXISTS exyron_paused_queues (
  queue TEXT PRIMARY KEY,
  paused_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- The format marker: one row, written by the program that sets up the store
CREATE TABLE IF NOT EXISTS exyron_meta (
  id INTEGER PRIMARY KEY CHECK (id = 1),
  major INTEGER NOT NULL,
  minor INTEGER NOT NULL
);
