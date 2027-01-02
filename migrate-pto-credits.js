const { Pool } = require('pg');
require('dotenv').config();

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl:
    process.env.PGSSLMODE === 'disable' ? false : { rejectUnauthorized: false },
});

const statements = [
  `CREATE TABLE IF NOT EXISTS public.pto_credit_accounts (
     user_email      text PRIMARY KEY,
     accrual_day     int NOT NULL CHECK (accrual_day BETWEEN 1 AND 31),
     opening_balance numeric(4,1) NOT NULL CHECK (opening_balance BETWEEN 0 AND 15),
     opening_date    date NOT NULL,
     updated_by      text NOT NULL,
     updated_at      timestamptz NOT NULL DEFAULT NOW()
   )`,
  `CREATE TABLE IF NOT EXISTS public.pto_credit_adjustments (
     id             bigserial PRIMARY KEY,
     user_email     text NOT NULL,
     effective_date date NOT NULL,
     amount         numeric(4,1) NOT NULL CHECK (amount <> 0),
     reason         text NOT NULL,
     created_by     text NOT NULL,
     created_at     timestamptz NOT NULL DEFAULT NOW()
   )`,
  `CREATE INDEX IF NOT EXISTS ix_pto_credit_adjustments_user
     ON public.pto_credit_adjustments(user_email, effective_date)`,
  `ALTER TABLE IF EXISTS public.pto_entries
     ADD COLUMN IF NOT EXISTS credit_override_by text`,
  `ALTER TABLE IF EXISTS public.pto_entries
     ADD COLUMN IF NOT EXISTS credit_override_reason text`,
];

(async () => {
  for (const sql of statements) {
    await pool.query(sql);
    console.log('OK:', sql.slice(0, 90));
  }
  console.log('\nMigration complete.');
  await pool.end();
})().catch((e) => {
  console.error('Migration failed:', e.message);
  process.exit(1);
});
