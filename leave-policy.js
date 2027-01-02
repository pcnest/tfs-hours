'use strict';

const { addYmdDays } = require('./missing-hours');

const MATERNITY_LEAVE_TYPE = 'Maternity';
const DEFAULT_MATERNITY_LEAVE_CALENDAR_DAYS = 60;
const FULL_DAY_HOURS = 8;
const CLIENT_EMAIL_SUFFIX = '@supplypro.com';

function parseMaternityLeaveDays(value, warn = console.warn) {
  const raw = String(value ?? '').trim();
  if (!raw) return DEFAULT_MATERNITY_LEAVE_CALENDAR_DAYS;
  const days = Number(raw);
  if (/^\d+$/.test(raw) && days >= 1 && days <= 366) return days;
  warn(
    `Invalid MATERNITY_LEAVE_CALENDAR_DAYS "${raw}"; using ${DEFAULT_MATERNITY_LEAVE_CALENDAR_DAYS}.`,
  );
  return DEFAULT_MATERNITY_LEAVE_CALENDAR_DAYS;
}

/** Last calendar day of a leave starting on startYmd (both ends inclusive). */
function maternityEndDate(startYmd, days) {
  return addYmdDays(startYmd, days - 1);
}

/**
 * Hours a pto_entries row counts for. Maternity rows also exist on holidays and
 * team-off days, so those shared-off hours are subtracted to avoid counting a
 * day twice. allLeaveTypes applies the same reduction to every row. Every column
 * is qualified because the shared-off tables reuse the names entry_date and hours.
 */
function creditedPtoHoursSql(
  alias = 'p',
  { includeTeamOff = true, allLeaveTypes = false } = {},
) {
  const sharedOff = [
    `COALESCE((SELECT SUM(ph.hours) FROM public.public_holidays ph WHERE ph.holiday_date = ${alias}.entry_date), 0)`,
  ];
  if (includeTeamOff) {
    sharedOff.push(
      `COALESCE((SELECT SUM(t.hours) FROM public.team_off_entries t WHERE t.entry_date = ${alias}.entry_date), 0)`,
    );
  }
  const reduced = `LEAST(${alias}.hours, GREATEST(0, ${FULL_DAY_HOURS} - ${sharedOff.join(' - ')}))`;
  if (allLeaveTypes) return reduced;
  return `CASE WHEN ${alias}.leave_type = '${MATERNITY_LEAVE_TYPE}'
      THEN ${reduced}
      ELSE ${alias}.hours END`;
}

/**
 * Offshore people get team-off days as holidays. The roster's Member Location
 * decides; a person who is not in the roster is offshore unless they have a
 * client-team email.
 */
function isOffshoreFiler({ memberLocation, email } = {}) {
  const location = String(memberLocation ?? '').trim().toLowerCase();
  if (location) return location === 'offshore';
  return !String(email ?? '').trim().toLowerCase().endsWith(CLIENT_EMAIL_SUFFIX);
}

/** A date is blocked when its off hours leave less room than the PTO asks for. */
function splitBlockedPtoDates(dates, offHoursByDate, hours) {
  const allowed = [];
  const blocked = [];
  for (const date of dates) {
    const offHours = Number(offHoursByDate.get(date) || 0);
    (hours > FULL_DAY_HOURS - offHours ? blocked : allowed).push(date);
  }
  return { allowed, blocked };
}

// Same identity match as the XLSX Developer report: UPN first, then the
// account name, so filing and reporting agree on who is offshore.
const MEMBER_LOCATION_SQL = `
  SELECT m.member_location
  FROM public.tfs_task_report_member_locations m
  WHERE m.assigned_upn_key = LOWER(TRIM($1))
     OR m.assigned_name_key = LOWER(TRIM(COALESCE((
       SELECT NULLIF(TRIM(u.name), '') FROM public.users u
       WHERE LOWER(TRIM(u.email)) = LOWER(TRIM($1))
       LIMIT 1
     ), $2)))
  ORDER BY CASE WHEN m.assigned_upn_key = LOWER(TRIM($1)) THEN 0 ELSE 1 END
  LIMIT 1
`;

const SHARED_OFF_HOURS_SQL = `
  SELECT ymd, SUM(hours)::double precision AS hours
  FROM (
    SELECT holiday_date::text AS ymd, hours
    FROM public.public_holidays WHERE holiday_date = ANY($1::date[])
    UNION ALL
    SELECT entry_date::text AS ymd, hours
    FROM public.team_off_entries WHERE entry_date = ANY($1::date[])
  ) off_days
  GROUP BY ymd
`;

/** Roster lookup plus the email rule, for one registered person. */
async function isOffshoreUser(db, { email, name }) {
  let memberLocation;
  try {
    const location = await db.query(MEMBER_LOCATION_SQL, [email, name]);
    memberLocation = location.rows[0]?.member_location;
  } catch (error) {
    // 42P01: the roster table only exists once the task report is migrated
    if (error?.code !== '42P01') throw error;
  }
  return isOffshoreFiler({ memberLocation, email });
}

/**
 * Splits the requested PTO dates into those that can be filed and those that
 * fall on a work holiday or team-off day. Only offshore filers are restricted.
 */
async function filterPtoDatesForFiler(db, { email, name, dates, hours }) {
  if (!(await isOffshoreUser(db, { email, name }))) {
    return { allowed: dates, blocked: [] };
  }
  const off = await db.query(SHARED_OFF_HOURS_SQL, [dates]);
  const offHoursByDate = new Map(off.rows.map((row) => [row.ymd, row.hours]));
  return splitBlockedPtoDates(dates, offHoursByDate, hours);
}

/** Returns an error message, or null when the leave can end on returnYmd. */
function validateEndEarly(rows, returnYmd) {
  if (!rows.length) return 'batch not found';
  if (rows.some((row) => row.leave_type !== MATERNITY_LEAVE_TYPE))
    return 'only maternity leave can be ended early';
  if (rows.some((row) => row.status !== 'approved'))
    return 'only approved leave can be ended early';
  const dates = rows.map((row) => row.entry_date).sort();
  if (!returnYmd) return 'return_date is required (YYYY-MM-DD)';
  if (returnYmd <= dates[0])
    return 'return_date must be after the first leave day';
  if (returnYmd > dates[dates.length - 1])
    return 'return_date must not be after the last leave day';
  return null;
}

module.exports = {
  MATERNITY_LEAVE_TYPE,
  DEFAULT_MATERNITY_LEAVE_CALENDAR_DAYS,
  parseMaternityLeaveDays,
  maternityEndDate,
  creditedPtoHoursSql,
  isOffshoreFiler,
  isOffshoreUser,
  splitBlockedPtoDates,
  filterPtoDatesForFiler,
  validateEndEarly,
};
