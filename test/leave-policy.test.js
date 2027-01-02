'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const {
  parseMaternityLeaveDays,
  maternityEndDate,
  creditedPtoHoursSql,
  isOffshoreFiler,
  splitBlockedPtoDates,
  validateEndEarly,
} = require('../leave-policy');

test('maternity duration defaults to 60 and rejects invalid values', () => {
  const warnings = [];
  const warn = (message) => warnings.push(message);
  assert.equal(parseMaternityLeaveDays(undefined, warn), 60);
  assert.equal(parseMaternityLeaveDays(' 105 ', warn), 105);
  assert.equal(warnings.length, 0);
  for (const bad of ['0', '-5', '1.5', 'sixty', '1000']) {
    assert.equal(parseMaternityLeaveDays(bad, warn), 60);
  }
  assert.equal(warnings.length, 5);
});

test('maternity end date counts calendar days inclusively', () => {
  // Saturday start, crossing a year boundary
  assert.equal(maternityEndDate('2026-12-26', 60), '2027-02-23');
  assert.equal(maternityEndDate('2026-03-01', 1), '2026-03-01');
  assert.equal(maternityEndDate(null, 60), null);
});

test('credited hours SQL qualifies columns and scopes shared-off tables', () => {
  const sql = creditedPtoHoursSql('p');
  assert.match(sql, /WHEN p\.leave_type = 'Maternity'/);
  assert.match(sql, /ph\.holiday_date = p\.entry_date/);
  assert.match(sql, /t\.entry_date = p\.entry_date/);
  assert.match(sql, /ELSE p\.hours END/);
  assert.doesNotMatch(
    creditedPtoHoursSql('p', { includeTeamOff: false }),
    /team_off_entries/,
  );
});

test('credited hours can be reduced for every leave type', () => {
  const sql = creditedPtoHoursSql('p', { allLeaveTypes: true });
  assert.match(sql, /^LEAST\(p\.hours/);
  assert.doesNotMatch(sql, /leave_type/);
});

test('offshore is decided by Member Location, then by email', () => {
  assert.equal(
    isOffshoreFiler({ memberLocation: ' offshore ', email: 'a@supplypro.com' }),
    true,
  );
  assert.equal(
    isOffshoreFiler({ memberLocation: 'US', email: 'a@example.com' }),
    false,
  );
  assert.equal(isOffshoreFiler({ email: 'a@example.com' }), true);
  assert.equal(isOffshoreFiler({ email: 'A@SupplyPro.com' }), false);
});

test('off days block only the PTO hours they leave no room for', () => {
  const off = new Map([
    ['2026-12-31', 8],
    ['2026-12-23', 4],
  ]);
  const dates = ['2026-12-23', '2026-12-30', '2026-12-31'];
  assert.deepEqual(splitBlockedPtoDates(dates, off, 8), {
    allowed: ['2026-12-30'],
    blocked: ['2026-12-23', '2026-12-31'],
  });
  assert.deepEqual(splitBlockedPtoDates(dates, off, 4), {
    allowed: ['2026-12-23', '2026-12-30'],
    blocked: ['2026-12-31'],
  });
});

test('end early is limited to approved maternity leave and valid dates', () => {
  const rows = ['2026-03-02', '2026-03-03', '2026-03-04'].map((entry_date) => ({
    entry_date,
    leave_type: 'Maternity',
    status: 'approved',
  }));
  assert.equal(validateEndEarly(rows, '2026-03-03'), null);
  assert.equal(validateEndEarly(rows, '2026-03-04'), null);
  assert.match(validateEndEarly(rows, '2026-03-02'), /after the first/);
  assert.match(validateEndEarly(rows, '2026-03-05'), /not be after/);
  assert.match(validateEndEarly(rows, ''), /required/);
  assert.match(validateEndEarly([], '2026-03-03'), /not found/);
  assert.match(
    validateEndEarly([{ ...rows[0], leave_type: 'Sick' }], '2026-03-03'),
    /only maternity/,
  );
  assert.match(
    validateEndEarly([{ ...rows[0], status: 'pending' }], '2026-03-03'),
    /only approved/,
  );
});
