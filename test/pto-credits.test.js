const { test, beforeEach, afterEach } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { PGlite } = require('@electric-sql/pglite');
const {
  accrualDatesBetween,
  replayCredits,
  canActOnCredits,
  parseCredits,
  loadCreditState,
  insertWithCreditCheck,
  saveCreditAccount,
  addCreditAdjustment,
} = require('../pto-credits');

const account = (overrides = {}) => ({
  accrualDay: 16,
  openingBalance: 5,
  openingDate: '2027-01-01',
  ...overrides,
});
const leave = (entryDate, credits = 1, extra = {}) => ({
  entryDate,
  credits,
  leaveType: 'Personal',
  status: 'approved',
  ...extra,
});
const replay = (overrides) =>
  replayCredits({ account: account(), today: '2027-01-20', ...overrides });

// ---------- Calculation ----------

test('accrual days past month end fall back to the last day', () => {
  assert.deepEqual(accrualDatesBetween('2027-01-01', '2027-04-30', 31), [
    '2027-01-31',
    '2027-02-28',
    '2027-03-31',
    '2027-04-30',
  ]);
  assert.deepEqual(accrualDatesBetween('2028-02-01', '2028-02-29', 30), [
    '2028-02-29',
  ]);
});

test('the opening date already includes that day', () => {
  const state = replayCredits({
    account: account({ openingDate: '2027-01-16' }),
    leave: [leave('2027-01-16'), leave('2027-01-10')],
    today: '2027-02-15',
  });
  assert.equal(state.balance, 5);
  assert.equal(state.nextAccrualDate, '2027-02-16');
});

test('credits stop at 15 and carry over the year end', () => {
  const state = replayCredits({
    account: account({ openingBalance: 13, openingDate: '2026-11-30' }),
    today: '2027-03-01',
  });
  assert.equal(state.balance, 15);
  assert.equal(state.ledger.filter((line) => line.lost).length, 1);
  const carried = replayCredits({
    account: account({ openingBalance: 4, openingDate: '2026-12-01' }),
    today: '2027-01-16',
  });
  assert.equal(carried.balance, 6);
});

test('leave on accrual day at the cap does not lose the credit', () => {
  const state = replay({
    account: account({ openingBalance: 15 }),
    leave: [leave('2027-01-16')],
  });
  assert.equal(state.balance, 15);
});

test('booked leave is reserved and still counts toward the cap', () => {
  const state = replay({
    account: account({ openingBalance: 15 }),
    leave: [leave('2027-02-10', 5)],
  });
  assert.equal(state.balance, 15);
  assert.equal(state.reserved, 5);
  assert.equal(state.available, 10);
  assert.equal(state.ledger.at(-1).balance, 10);
});

test('later accruals do not count toward leave booked today', () => {
  const state = replayCredits({
    account: account({ openingBalance: 0 }),
    leave: [leave('2027-01-20')],
    today: '2027-01-02',
  });
  assert.equal(state.available, -1);
});

test('later accruals repay a negative balance', () => {
  const state = replayCredits({
    account: account({ openingBalance: 0 }),
    leave: [leave('2027-01-05', 2)],
    today: '2027-03-20',
  });
  assert.equal(state.balance, 1);
});

test('maternity leave uses no credits', () => {
  const state = replay({
    leave: [leave('2027-01-05', 1, { leaveType: 'Maternity' })],
  });
  assert.equal(state.balance, 6);
});

test('adjustments are capped upward and dated after the opening', () => {
  const state = replay({
    account: account({ openingBalance: 14 }),
    adjustments: [
      { effectiveDate: '2027-01-18', amount: 5, reason: 'r' },
      { effectiveDate: '2027-01-01', amount: -9, reason: 'ignored' },
    ],
  });
  assert.equal(state.balance, 15);
});

test('a PM cannot act on their own credits', () => {
  assert.equal(canActOnCredits('pm', 'a@x.com', 'A@x.com'), false);
  assert.equal(canActOnCredits('pm', 'a@x.com', 'b@x.com'), true);
  assert.equal(canActOnCredits('admin', 'a@x.com', 'a@x.com'), true);
  assert.equal(canActOnCredits('lead', 'a@x.com', 'b@x.com'), false);
});

test('credits are entered in half days', () => {
  assert.equal(parseCredits('2.5'), 2.5);
  assert.equal(parseCredits('-1'), -1);
  for (const bad of ['', null, 'x', '0.25']) assert.equal(parseCredits(bad), null);
});

// ---------- Filing and accounts, in isolated PostgreSQL ----------

const EMAIL = 'dev@example.com';
const TODAY = '2027-01-04';
let db;

beforeEach(async () => {
  db = new PGlite();
  await db.exec(`
    CREATE TABLE users (email text, name text);
    CREATE TABLE pto_entries (
      id bigserial PRIMARY KEY, user_upn text, user_name text, entry_date date,
      hours numeric, day_part text, leave_type text, status text
    );
    CREATE TABLE public_holidays (holiday_date date, hours numeric);
    CREATE TABLE team_off_entries (entry_date date, hours numeric);
    INSERT INTO users VALUES ('dev@example.com', 'Dana Dev');
  `);
  // The same statements the migration runs
  const migration = fs.readFileSync(
    path.join(__dirname, '..', 'migrate-pto-credits.js'),
    'utf8',
  );
  for (const [, sql] of migration.matchAll(/^ {2}`([^`]+)`,$/gm))
    await db.exec(sql);
});

afterEach(async () => {
  await db.close();
});

const setUp = (openingBalance, openingDate = '2027-01-01') =>
  saveCreditAccount(db, {
    email: EMAIL,
    accrualDay: 16,
    openingBalance,
    openingDate,
    actorEmail: 'pm@example.com',
    today: TODAY,
  });

const addRow = async (date, hours = 8, extra = {}) => {
  const r = await db.query(
    `INSERT INTO pto_entries (user_upn, user_name, entry_date, hours, day_part, leave_type, status)
     VALUES ($1, $2, $3, $4, $5, $6, $7) RETURNING id`,
    [
      extra.upn ?? EMAIL,
      'Dana Dev',
      date,
      hours,
      extra.dayPart ?? null,
      extra.leaveType ?? 'Personal',
      extra.status ?? 'pending',
    ],
  );
  return r.rows[0];
};

async function file(dates, { hours = 8, dayPart = null, ...options } = {}) {
  await db.exec('BEGIN');
  const result = await insertWithCreditCheck(
    db,
    {
      email: EMAIL,
      leaveType: 'Personal',
      dates,
      hours,
      dayPart,
      today: TODAY,
      actorEmail: 'pm@example.com',
      privileged: false,
      ...options,
    },
    async () => {
      const rows = [];
      for (const date of dates)
        rows.push(await addRow(date, hours, { dayPart, ...options }));
      return rows;
    },
  );
  await db.exec(result.error ? 'ROLLBACK' : 'COMMIT');
  return result;
}

const rowCount = async () =>
  Number((await db.query('SELECT COUNT(*) AS n FROM pto_entries')).rows[0].n);
const available = async () =>
  (await loadCreditState(db, EMAIL, TODAY)).available;

test('a person without an account is not restricted', async () => {
  const result = await file(['2027-01-05', '2027-01-06']);
  assert.equal(result.credits, null);
  assert.equal(await rowCount(), 2);
});

test('the per-person lock is taken before anything is read', async () => {
  await setUp(1);
  const statements = [];
  const spy = {
    query: (sql, params) => {
      statements.push(sql);
      return db.query(sql, params);
    },
  };
  await db.exec('BEGIN');
  await insertWithCreditCheck(
    spy,
    {
      email: EMAIL,
      leaveType: 'Personal',
      dates: ['2027-01-05'],
      hours: 8,
      today: TODAY,
    },
    async () => [await addRow('2027-01-05')],
  );
  await db.exec('COMMIT');
  assert.match(statements[0], /pg_advisory_xact_lock/);
});

test('pending requests reserve credits and a short request is not saved', async () => {
  await setUp(1.5);
  const ok = await file(['2027-01-05']);
  assert.deepEqual(ok.credits, { cost: 1, available: 0.5, overridden: false });

  const short = await file(['2027-01-06']);
  assert.equal(short.error.status, 409);
  assert.equal(short.error.body.code, 'insufficient_credits');
  assert.equal(short.error.body.cost, 1);
  assert.equal(short.error.body.available, 0.5);
  assert.equal(short.error.body.canOverride, false);
  assert.equal(await rowCount(), 1);

  const half = await file(['2027-01-06'], { hours: 4, dayPart: 'first_half' });
  assert.equal(half.credits.available, 0);
});

test('denied and cancelled leave gives the credit back', async () => {
  await setUp(1);
  await file(['2027-01-05']);
  assert.equal(await available(), 0);
  for (const status of ['denied', 'cancelled']) {
    await db.query('UPDATE pto_entries SET status = $1', [status]);
    assert.equal(await available(), 1);
  }
});

test('only a privileged actor with a reason can override', async () => {
  await setUp(0);
  const noReason = await file(['2027-01-05'], { privileged: true });
  assert.equal(noReason.error.body.canOverride, true);
  const notAllowed = await file(['2027-01-05'], { overrideReason: 'sick' });
  assert.equal(notAllowed.error.status, 409);

  const ok = await file(['2027-01-05'], {
    privileged: true,
    overrideReason: 'sick',
  });
  assert.deepEqual(ok.credits, { cost: 1, available: -1, overridden: true });
  const saved = await db.query('SELECT * FROM pto_entries');
  assert.equal(saved.rows.length, 1);
  assert.equal(saved.rows[0].credit_override_by, 'pm@example.com');
  assert.equal(saved.rows[0].credit_override_reason, 'sick');
});

test('holidays and team-off days cost nothing', async () => {
  await db.exec(`
    INSERT INTO public_holidays VALUES ('2027-01-05', 8);
    INSERT INTO team_off_entries VALUES ('2027-01-06', 8);
  `);
  await setUp(0);
  const free = await file(['2027-01-05', '2027-01-06']);
  assert.equal(free.credits.cost, 0);
});

test('a day cannot hold more than 8 hours', async () => {
  await setUp(10);
  await file(['2027-01-05'], { hours: 4, dayPart: 'first_half' });
  const sameHalf = await file(['2027-01-05'], {
    hours: 4,
    dayPart: 'first_half',
  });
  assert.match(sameHalf.error.body.error, /half/);
  const full = await file(['2027-01-05']);
  assert.match(full.error.body.error, /already filed/);
  const other = await file(['2027-01-05'], {
    hours: 4,
    dayPart: 'second_half',
  });
  assert.equal(other.credits.cost, 0.5);
});

test('only a privileged actor can file on or before the opening date', async () => {
  await setUp(5);
  const staff = await file(['2027-01-01']);
  assert.equal(staff.error.status, 400);
  const manager = await file(['2027-01-01'], { privileged: true });
  assert.equal(manager.credits.cost, 0);
});

test('backdated leave after the opening date is charged', async () => {
  await setUp(5, '2026-12-01');
  const result = await file(['2026-12-28']);
  assert.equal(result.credits.cost, 1);
  assert.equal(result.credits.available, 5);
});

test('old rows that hold a name match only a unique name', async () => {
  await setUp(5);
  await addRow('2027-01-05', 8, { upn: 'Dana Dev' });
  assert.equal(await available(), 4);
  await db.query(`INSERT INTO users VALUES ('other@example.com', 'Dana Dev')`);
  assert.equal(await available(), 5);
});

test('changing the accrual day needs a newer opening date', async () => {
  await setUp(5, '2026-11-01');
  const save = (accrualDay, openingDate) =>
    saveCreditAccount(db, {
      email: EMAIL,
      accrualDay,
      openingBalance: 5,
      openingDate,
      actorEmail: 'pm@example.com',
      today: TODAY,
    });
  assert.match((await save(20, '2026-11-01')).error, /new opening balance/);
  assert.equal((await save(16, '2026-11-01')).account.accrualDay, 16);
  assert.equal((await save(20, TODAY)).account.accrualDay, 20);
});

test('account and adjustment input is validated', async () => {
  assert.match((await setUp(16)).error, /0 to 15/);
  assert.match((await setUp(1, '2027-02-01')).error, /future/);
  const adjust = (values) =>
    addCreditAdjustment(db, {
      email: EMAIL,
      amount: 1,
      reason: 'fix',
      actorEmail: 'pm@example.com',
      today: TODAY,
      ...values,
    });
  assert.match((await adjust({})).error, /no credit account/);
  await setUp(1, '2027-01-01');
  assert.match((await adjust({ amount: 0 })).error, /non-zero/);
  assert.match((await adjust({ reason: null })).error, /reason/);
  assert.match(
    (await adjust({ effectiveDate: '2027-01-01' })).error,
    /after the opening date/,
  );
  assert.match((await adjust({ effectiveDate: '2027-01-05' })).error, /future/);
  assert.deepEqual(await adjust({}), {});
  assert.equal(await available(), 2);
});
