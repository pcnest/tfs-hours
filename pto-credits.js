'use strict';

// PTO credits are never stored as a balance. They are replayed from an opening
// balance: monthly accruals, manual adjustments and the leave rows themselves,
// so cancel, deny, end-early and direct SQL edits need no extra bookkeeping.

const {
  MATERNITY_LEAVE_TYPE,
  creditedPtoHoursSql,
} = require('./leave-policy');

const CREDIT_CAP = 15;
const ACCRUAL_CREDITS = 1;
const HOURS_PER_CREDIT = 8;

// ---------- Calculation ----------

/** The accrual date in a month; days 29-31 fall back to month end. */
function accrualDateFor(year, monthIndex, accrualDay) {
  const lastDay = new Date(Date.UTC(year, monthIndex + 1, 0)).getUTCDate();
  return new Date(Date.UTC(year, monthIndex, Math.min(accrualDay, lastDay)))
    .toISOString()
    .slice(0, 10);
}

/** Accrual dates after afterYmd, up to and including throughYmd. */
function accrualDatesBetween(afterYmd, throughYmd, accrualDay) {
  const year = Number(afterYmd.slice(0, 4));
  const monthIndex = Number(afterYmd.slice(5, 7)) - 1;
  const dates = [];
  for (let offset = 0; ; offset++) {
    const date = accrualDateFor(year, monthIndex + offset, accrualDay);
    if (date > throughYmd) return dates;
    if (date > afterYmd) dates.push(date);
  }
}

function nextAccrualDate(afterYmd, accrualDay) {
  const year = Number(afterYmd.slice(0, 4));
  const monthIndex = Number(afterYmd.slice(5, 7)) - 1;
  const thisMonth = accrualDateFor(year, monthIndex, accrualDay);
  return thisMonth > afterYmd
    ? thisMonth
    : accrualDateFor(year, monthIndex + 1, accrualDay);
}

/**
 * account: { accrualDay, openingBalance, openingDate }. The opening balance is
 * the balance at the end of openingDate.
 * leave: active rows as { id, entryDate, leaveType, status, credits }.
 * adjustments: { effectiveDate, amount, reason, createdBy }.
 *
 * `available` is today's balance minus leave booked for later dates.
 */
function replayCredits({ account, adjustments = [], leave = [], today }) {
  const { accrualDay, openingBalance, openingDate } = account;
  // On one date: leave, then accrual, then adjustments. Leave goes first so a
  // person at the cap does not lose a credit by taking leave on accrual day.
  const events = [
    ...leave
      .filter(
        (row) =>
          row.leaveType !== MATERNITY_LEAVE_TYPE && row.entryDate > openingDate,
      )
      .map((row) => ({ date: row.entryDate, order: 0, type: 'leave', row })),
    ...accrualDatesBetween(openingDate, today, accrualDay).map((date) => ({
      date,
      order: 1,
      type: 'accrual',
    })),
    ...adjustments
      .filter(
        (row) =>
          row.effectiveDate > openingDate && row.effectiveDate <= today,
      )
      .map((row) => ({
        date: row.effectiveDate,
        order: 2,
        type: 'adjustment',
        row,
      })),
  ].sort((a, b) => a.date.localeCompare(b.date) || a.order - b.order);

  let balance = openingBalance;
  let reserved = 0;
  let usedThisYear = 0;
  const ledger = [
    { date: openingDate, type: 'opening', amount: openingBalance, balance },
  ];

  for (const { date, type, row } of events) {
    if (type === 'leave') {
      const line = {
        date,
        type,
        amount: -row.credits,
        leaveType: row.leaveType,
        status: row.status,
      };
      if (date > today) {
        reserved += row.credits;
        line.reserved = true;
      } else {
        balance -= row.credits;
        if (date.slice(0, 4) === today.slice(0, 4)) usedThisYear += row.credits;
      }
      ledger.push({ ...line, balance: balance - reserved });
      continue;
    }

    const requested = type === 'accrual' ? ACCRUAL_CREDITS : row.amount;
    const amount =
      requested > 0
        ? Math.max(0, Math.min(requested, CREDIT_CAP - balance))
        : requested;
    balance += amount;
    const line = { date, type, amount, balance };
    if (amount < requested) line.lost = requested - amount;
    if (type === 'adjustment') {
      line.reason = row.reason;
      line.createdBy = row.createdBy;
    }
    ledger.push(line);
  }

  return {
    balance,
    reserved,
    available: balance - reserved,
    usedThisYear,
    nextAccrualDate: nextAccrualDate(
      today > openingDate ? today : openingDate,
      accrualDay,
    ),
    ledger,
  };
}

/** Admins act on anyone; a PM acts on anyone but themselves. */
function canActOnCredits(actorRole, actorEmail, targetEmail) {
  if (actorRole === 'admin') return true;
  if (actorRole !== 'pm') return false;
  const key = (v) =>
    String(v ?? '')
      .trim()
      .toLowerCase();
  return key(actorEmail) !== key(targetEmail);
}

/** Credits move in half days. Returns null for anything else. */
function parseCredits(value) {
  if (value === null || value === undefined || String(value).trim() === '')
    return null;
  const n = Number(value);
  return Number.isFinite(n) && Number.isInteger(n * 2) ? n : null;
}

const fmtCredits = (n) => String(Number(Number(n).toFixed(2)));

// ---------- Storage ----------

const emailKey = (email) =>
  String(email ?? '')
    .trim()
    .toLowerCase();

const ACCOUNT_SQL = `
  SELECT user_email, accrual_day, opening_balance::float8 AS opening_balance,
         opening_date::text AS opening_date, updated_by, updated_at
  FROM public.pto_credit_accounts
  WHERE user_email = $1
`;

async function loadCreditAccount(db, email) {
  const r = await db.query(ACCOUNT_SQL, [emailKey(email)]);
  const row = r.rows[0];
  if (!row) return null;
  return {
    email: row.user_email,
    accrualDay: Number(row.accrual_day),
    openingBalance: Number(row.opening_balance),
    openingDate: row.opening_date,
    updatedBy: row.updated_by,
    updatedAt: row.updated_at,
  };
}

// Old rows can hold a name in user_upn. A name identifies a person only when
// exactly one registered user has it.
const UNIQUE_NAME_SQL = `
  SELECT LOWER(TRIM(u.name)) AS name
  FROM public.users u
  WHERE LOWER(TRIM(u.email)) = $1
    AND NULLIF(TRIM(u.name), '') IS NOT NULL
    AND (SELECT COUNT(*) FROM public.users o
         WHERE LOWER(TRIM(o.name)) = LOWER(TRIM(u.name))) = 1
`;

const LEAVE_SQL = `
  SELECT p.id, p.entry_date::text AS entry_date, p.leave_type, p.status,
         p.hours::float8 AS hours, p.day_part,
         (${creditedPtoHoursSql('p', { allLeaveTypes: true })})::float8 AS credited_hours
  FROM public.pto_entries p
  WHERE COALESCE(p.status, '') NOT IN ('denied', 'cancelled')
    AND (
      LOWER(TRIM(p.user_upn)) = $1
      OR (
        COALESCE(p.user_upn, '') NOT LIKE '%@%'
        AND $2::text IN (LOWER(TRIM(p.user_upn)), LOWER(TRIM(p.user_name)))
      )
    )
  ORDER BY p.entry_date, p.id
`;

async function loadLeaveRows(db, email) {
  const key = emailKey(email);
  const name = (await db.query(UNIQUE_NAME_SQL, [key])).rows[0]?.name ?? null;
  const r = await db.query(LEAVE_SQL, [key, name]);
  return r.rows.map((row) => ({
    id: String(row.id),
    entryDate: row.entry_date,
    leaveType: row.leave_type,
    status: row.status,
    hours: Number(row.hours),
    dayPart: row.day_part,
    credits: Number(row.credited_hours) / HOURS_PER_CREDIT,
  }));
}

async function loadAdjustments(db, email) {
  const r = await db.query(
    `SELECT effective_date::text AS effective_date, amount::float8 AS amount,
            reason, created_by
     FROM public.pto_credit_adjustments
     WHERE user_email = $1
     ORDER BY effective_date, id`,
    [emailKey(email)],
  );
  return r.rows.map((row) => ({
    effectiveDate: row.effective_date,
    amount: Number(row.amount),
    reason: row.reason,
    createdBy: row.created_by,
  }));
}

/** The replayed state for one person, or null when they are not tracked. */
async function loadCreditState(db, email, today) {
  const account = await loadCreditAccount(db, email);
  if (!account) return null;
  const leave = await loadLeaveRows(db, email);
  const adjustments = await loadAdjustments(db, email);
  return {
    account,
    leave,
    adjustments,
    ...replayCredits({ account, adjustments, leave, today }),
  };
}

// ---------- Filing ----------

/** Error message when the new hours do not fit on a date, otherwise null. */
function findDayConflict(leave, dates, hours, dayPart) {
  for (const date of dates) {
    const sameDay = leave.filter((row) => row.entryDate === date);
    const total = sameDay.reduce((sum, row) => sum + row.hours, 0);
    if (total + hours > HOURS_PER_CREDIT)
      return `${fmtCredits(total)} hrs of leave is already filed on ${date}`;
    if (dayPart && sameDay.some((row) => row.dayPart === dayPart))
      return `that half of ${date} is already filed`;
  }
  return null;
}

/**
 * Runs `insert` under a per-person lock and checks the result against the
 * person's credits. Call inside a transaction on `client`; when the result has
 * an `error`, the caller must roll back.
 *
 * `privileged` means the actor may override a shortfall for this person.
 */
async function insertWithCreditCheck(
  client,
  {
    email,
    leaveType,
    dates,
    hours,
    dayPart,
    today,
    actorEmail,
    privileged,
    overrideReason,
  },
  insert,
) {
  if (leaveType === MATERNITY_LEAVE_TYPE)
    return { rows: await insert(), credits: null };

  // Held until commit, so two submits cannot spend the same credit
  await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', [
    `pto-credits:${emailKey(email)}`,
  ]);
  const account = await loadCreditAccount(client, email);
  if (!account) return { rows: await insert(), credits: null };

  if (!privileged && dates.some((date) => date <= account.openingDate)) {
    return {
      error: {
        status: 400,
        body: {
          error: `leave on or before ${account.openingDate} is already part of the opening balance; ask a PM or admin to file it`,
        },
      },
    };
  }

  const existing = await loadLeaveRows(client, email);
  const conflict = findDayConflict(existing, dates, hours, dayPart);
  if (conflict) return { error: { status: 409, body: { error: conflict } } };

  const rows = await insert();
  const ids = new Set(rows.map((row) => String(row.id)));
  const state = await loadCreditState(client, email, today);
  const cost = state.leave
    .filter((row) => ids.has(row.id) && row.entryDate > account.openingDate)
    .reduce((sum, row) => sum + row.credits, 0);
  const credits = {
    cost,
    available: state.available,
    overridden: false,
  };

  // A request that costs nothing is accepted even on a negative balance
  if (cost === 0 || state.available >= 0) return { rows, credits };

  const availableBefore = replayCredits({
    account,
    adjustments: state.adjustments,
    leave: state.leave.filter((row) => !ids.has(row.id)),
    today,
  }).available;

  if (!privileged || !overrideReason) {
    return {
      error: {
        status: 409,
        body: {
          code: 'insufficient_credits',
          error: `insufficient PTO credits: this request needs ${fmtCredits(cost)}, available ${fmtCredits(availableBefore)}`,
          cost,
          available: availableBefore,
          canOverride: privileged,
        },
      },
    };
  }

  await client.query(
    `UPDATE public.pto_entries
     SET credit_override_by = $1, credit_override_reason = $2
     WHERE id = ANY($3::bigint[])`,
    [actorEmail, overrideReason, rows.map((row) => row.id)],
  );
  return { rows, credits: { ...credits, overridden: true } };
}

// ---------- Account management ----------

/** Returns { error } or { account }. */
async function saveCreditAccount(
  db,
  { email, accrualDay, openingBalance, openingDate, actorEmail, today },
) {
  const day = Number(accrualDay);
  const balance = parseCredits(openingBalance);
  if (!Number.isInteger(day) || day < 1 || day > 31)
    return { error: 'accrual_day must be a whole number from 1 to 31' };
  if (balance === null || balance < 0 || balance > CREDIT_CAP)
    return {
      error: `opening_balance must be from 0 to ${CREDIT_CAP}, in half days`,
    };
  if (!openingDate) return { error: 'opening_date is required (YYYY-MM-DD)' };
  if (openingDate > today)
    return { error: 'opening_date cannot be in the future' };

  const current = await loadCreditAccount(db, email);
  if (
    current &&
    current.accrualDay !== day &&
    openingDate <= current.openingDate &&
    accrualDatesBetween(current.openingDate, today, current.accrualDay).length
  ) {
    return {
      error: `changing the accrual day needs a new opening balance with a date after ${current.openingDate}`,
    };
  }

  await db.query(
    `INSERT INTO public.pto_credit_accounts
       (user_email, accrual_day, opening_balance, opening_date, updated_by, updated_at)
     VALUES ($1, $2, $3, $4::date, $5, NOW())
     ON CONFLICT (user_email) DO UPDATE
     SET accrual_day = EXCLUDED.accrual_day,
         opening_balance = EXCLUDED.opening_balance,
         opening_date = EXCLUDED.opening_date,
         updated_by = EXCLUDED.updated_by,
         updated_at = NOW()`,
    [emailKey(email), day, balance, openingDate, actorEmail],
  );
  return { account: await loadCreditAccount(db, email) };
}

/** Returns { error } or {} once the adjustment is recorded. */
async function addCreditAdjustment(
  db,
  { email, amount, reason, effectiveDate, actorEmail, today },
) {
  const value = parseCredits(amount);
  if (value === null || value === 0 || Math.abs(value) > CREDIT_CAP)
    return {
      error: `amount must be a non-zero number of half days, at most ${CREDIT_CAP}`,
    };
  if (!reason) return { error: 'reason is required' };
  const account = await loadCreditAccount(db, email);
  if (!account) return { error: 'this person has no credit account yet' };
  const date = effectiveDate || today;
  if (date > today) return { error: 'effective_date cannot be in the future' };
  if (date <= account.openingDate)
    return {
      error: `effective_date must be after the opening date ${account.openingDate}; change the opening balance instead`,
    };

  await db.query(
    `INSERT INTO public.pto_credit_adjustments
       (user_email, effective_date, amount, reason, created_by)
     VALUES ($1, $2::date, $3, $4, $5)`,
    [emailKey(email), date, value, reason, actorEmail],
  );
  return {};
}

module.exports = {
  CREDIT_CAP,
  accrualDatesBetween,
  replayCredits,
  canActOnCredits,
  parseCredits,
  loadCreditState,
  insertWithCreditCheck,
  saveCreditAccount,
  addCreditAdjustment,
};
