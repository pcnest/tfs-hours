-- Sync runs (one row per agent execution)
CREATE TABLE IF NOT EXISTS public.tfs_hours_runs (
  run_id     bigserial PRIMARY KEY,
  run_at     timestamptz NOT NULL,
  source     text NOT NULL,
  item_count int NOT NULL
);

-- Latest state per Task (fast grid / lookup)
CREATE TABLE IF NOT EXISTS public.tfs_task_hours_latest (
  task_id            int PRIMARY KEY,
  task_title         text,
  task_changed_date  timestamptz,
  task_activity      text,
  task_assigned_to   text,
  task_assigned_upn  text,
  task_actual_hours  double precision,

  parent_id          int,
  parent_type        text,
  parent_title       text,
  account_code       int,

  synced_at          timestamptz NOT NULL
);

-- Snapshots per run (for deltas / rollups)
CREATE TABLE IF NOT EXISTS public.tfs_task_hours_snapshots (
  run_id            bigint NOT NULL REFERENCES public.tfs_hours_runs(run_id),
  snapshot_at       timestamptz NOT NULL,

  task_id           int NOT NULL,
  task_assigned_upn text,
  task_assigned_to  text,
  task_changed_date timestamptz,
  task_activity     text,
  task_actual_hours double precision,

  parent_id         int,
  account_code      int,

  PRIMARY KEY (run_id, task_id)
);

CREATE INDEX IF NOT EXISTS ix_hours_snap_task_time
  ON public.tfs_task_hours_snapshots(task_id, snapshot_at);

CREATE INDEX IF NOT EXISTS ix_hours_snap_time
  ON public.tfs_task_hours_snapshots(snapshot_at);

CREATE INDEX IF NOT EXISTS ix_hours_latest_assigned
  ON public.tfs_task_hours_latest(task_assigned_upn);

-- PTO credits (PTO_CREDITS_ENABLED). Balances are calculated, not stored.
CREATE TABLE IF NOT EXISTS public.pto_credit_accounts (
  user_email      text PRIMARY KEY,
  accrual_day     int NOT NULL CHECK (accrual_day BETWEEN 1 AND 31),
  opening_balance numeric(4,1) NOT NULL CHECK (opening_balance BETWEEN 0 AND 15),
  opening_date    date NOT NULL,
  updated_by      text NOT NULL,
  updated_at      timestamptz NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS public.pto_credit_adjustments (
  id             bigserial PRIMARY KEY,
  user_email     text NOT NULL,
  effective_date date NOT NULL,
  amount         numeric(4,1) NOT NULL CHECK (amount <> 0),
  reason         text NOT NULL,
  created_by     text NOT NULL,
  created_at     timestamptz NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS ix_pto_credit_adjustments_user
  ON public.pto_credit_adjustments(user_email, effective_date);

ALTER TABLE IF EXISTS public.pto_entries
  ADD COLUMN IF NOT EXISTS credit_override_by text;

ALTER TABLE IF EXISTS public.pto_entries
  ADD COLUMN IF NOT EXISTS credit_override_reason text;
