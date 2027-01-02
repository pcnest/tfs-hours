'use strict';

// PTO credits through the real filing route, with the approval rules applied.
const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { createApp, email, skip } = require('../test-support/pto-harness');
const { saveCreditAccount } = require('../pto-credits');

const today = new Date().toISOString().slice(0, 10);
const migration = fs
  .readFileSync(path.join(__dirname, '..', 'migrate-pto-credits.js'), 'utf8')
  .replace(/\r\n/g, '\n');
const statements = [...migration.matchAll(/^ {2}`([^`]+)`,$/gm)].map((m) => m[1]);

/** An app with credits on, where `owner` holds `balance` credits. */
async function appWithCredits(owner, balance) {
  const app = await createApp({
    PTO_CREDITS_ENABLED: true,
    TASK_REPORT_ENABLED: false,
  });
  for (const sql of statements) await app.db.exec(sql);
  await app.db.exec('TRUNCATE public.pto_credit_accounts, public.pto_credit_adjustments');
  const saved = await saveCreditAccount(app.db, {
    email: email(owner),
    accrualDay: 16,
    openingBalance: balance,
    openingDate: today,
    actorEmail: email('admin'),
    today,
  });
  assert.equal(saved.error, undefined);
  return app;
}

test('a short request is refused and nothing is saved', { skip }, async () => {
  const app = await appWithCredits('dev', 0);
  for (const [who, extra] of [
    ['pm', {}],
    ['dev', { override_reason: 'please' }],
  ]) {
    const res = await app.file(who, 'dev', extra);
    assert.equal(res.statusCode, 409);
    assert.equal(res.body.code, 'insufficient_credits');
  }
  assert.deepEqual(await app.rows(), []);
  assert.equal(app.mails.length, 0);
});

test('a PM override is saved with the PM approval and explained in the email', { skip }, async () => {
  const app = await appWithCredits('dev', 0);
  const res = await app.file('pm', 'dev', { override_reason: 'family emergency' });
  assert.equal(res.body.ok, true, res.body.error);
  assert.equal(res.body.credits.overridden, true);
  const [row] = await app.rows();
  assert.equal(row.status, 'approved');
  assert.equal(row.approved_by_pm, email('pm'));
  assert.equal(row.credit_override_by, email('pm'));
  assert.equal(row.credit_override_reason, 'family emergency');
  assert.ok(app.mails.some((mail) => mail.html.includes('family emergency')));
});

test('a refused special-team filing leaves no external approval link', { skip }, async () => {
  const short = await appWithCredits('sqa', 0);
  const refused = await short.file('spm', 'sqa');
  assert.equal(refused.statusCode, 409);
  const tokens = await short.db.query('SELECT * FROM public.pto_external_approval_tokens');
  assert.deepEqual(tokens.rows, []);
  assert.deepEqual(await short.rows(), []);

  const app = await appWithCredits('sqa', 1);
  const filed = await app.file('spm', 'sqa');
  assert.equal(filed.body.ok, true, filed.body.error);
  assert.equal(filed.body.submissionStatus, 'external_pending');
  assert.equal(filed.body.credits.available, 0);
});
