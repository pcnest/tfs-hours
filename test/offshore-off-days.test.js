const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { PGlite } = require('@electric-sql/pglite');
const { filterPtoDatesForFiler } = require('../leave-policy');

// December 2026 in isolated PostgreSQL, not the application's live database:
// work holidays on the 24th and 25th, and a team-off day on the 31st.
const HOLIDAY_DATES = ['2026-12-24', '2026-12-25', '2026-12-31'];
let db;

before(async () => {
  db = new PGlite();
  await db.exec(`
    CREATE TABLE tfs_task_report_member_locations (
      id int, assigned_upn_key text, assigned_name text,
      assigned_name_key text, member_location text
    );
    CREATE TABLE users (email text, name text);
    CREATE TABLE public_holidays (holiday_date date, hours numeric);
    CREATE TABLE team_off_entries (entry_date date, hours numeric);

    INSERT INTO tfs_task_report_member_locations VALUES
      (1, NULL, 'Offshore Dev', 'offshore dev', ' Offshore '),
      (2, 'us@supplypro.com', 'Client Dev', 'client dev', 'US');
    INSERT INTO users VALUES
      ('off@example.com', 'Offshore Dev'),
      ('us@supplypro.com', 'Client Dev');
    INSERT INTO public_holidays VALUES ('2026-12-24', 8), ('2026-12-25', 8);
    INSERT INTO team_off_entries VALUES ('2026-12-31', 8);
  `);
});

after(async () => { if (db) await db.close(); });

const filter = (email, name, dates = HOLIDAY_DATES) =>
  filterPtoDatesForFiler(db, { email, name, dates, hours: 8 });

test('offshore filers cannot file PTO on holidays or team-off days', async () => {
  assert.deepEqual(await filter('off@example.com', 'Someone Else'), {
    allowed: [],
    blocked: HOLIDAY_DATES,
  });
  assert.deepEqual(
    await filter('off@example.com', 'Offshore Dev', ['2026-12-30', '2026-12-31']),
    { allowed: ['2026-12-30'], blocked: ['2026-12-31'] },
  );
});

test('US filers are not restricted, and unknown filers are decided by email', async () => {
  assert.deepEqual((await filter('us@supplypro.com', 'Client Dev')).blocked, []);
  assert.deepEqual((await filter('new@supplypro.com', 'New Person')).blocked, []);
  assert.deepEqual(
    (await filter('new@example.com', 'New Person')).blocked,
    HOLIDAY_DATES,
  );
});

test('a missing roster table falls back to the email rule', async () => {
  const missing = {
    query: (sql, params) => {
      if (sql.includes('tfs_task_report_member_locations')) {
        return Promise.reject(Object.assign(new Error('no table'), { code: '42P01' }));
      }
      return db.query(sql, params);
    },
  };
  const result = await filterPtoDatesForFiler(missing, {
    email: 'off@example.com',
    name: 'Offshore Dev',
    dates: HOLIDAY_DATES,
    hours: 8,
  });
  assert.deepEqual(result.blocked, HOLIDAY_DATES);
});
