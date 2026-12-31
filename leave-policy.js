'use strict';

const { addYmdDays } = require('./missing-hours');

const MATERNITY_LEAVE_TYPE = 'Maternity';
const DEFAULT_MATERNITY_LEAVE_CALENDAR_DAYS = 60;
const FULL_DAY_HOURS = 8;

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
 * day twice. Every column is qualified because the shared-off tables reuse the
 * names entry_date and hours.
 */
function creditedPtoHoursSql(alias = 'p', { includeTeamOff = true } = {}) {
  const sharedOff = [
    `COALESCE((SELECT SUM(ph.hours) FROM public.public_holidays ph WHERE ph.holiday_date = ${alias}.entry_date), 0)`,
  ];
  if (includeTeamOff) {
    sharedOff.push(
      `COALESCE((SELECT SUM(t.hours) FROM public.team_off_entries t WHERE t.entry_date = ${alias}.entry_date), 0)`,
    );
  }
  return `CASE WHEN ${alias}.leave_type = '${MATERNITY_LEAVE_TYPE}'
      THEN LEAST(${alias}.hours, GREATEST(0, ${FULL_DAY_HOURS} - ${sharedOff.join(' - ')}))
      ELSE ${alias}.hours END`;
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
  validateEndEarly,
};
