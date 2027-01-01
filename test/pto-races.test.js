'use strict';

// Each case: A reads the request, B acts on it and finishes, then A writes.
// This proves the status rechecks, not database lock contention.
const test = require('node:test');
const assert = require('node:assert/strict');
const { createApp, skip } = require('../test-support/pto-harness');

const SINGLE = ['2099-03-02'];
const BATCH = ['2099-03-02', '2099-03-03', '2099-03-04'];

const CASES = [
  // name, owner, status, A [who, action], B [who, action], status after
  ['lead approve after cancel', 'dev', 'pending', ['lead', 'approve'], ['dev', 'cancel'], 'cancelled'],
  ['lead approve after deny', 'dev', 'pending', ['lead', 'approve'], ['lead2', 'deny'], 'denied'],
  ['PM approve after cancel', 'dev', 'lead_approved', ['pm', 'approve'], ['dev', 'cancel'], 'cancelled'],
  ['PM approve after deny', 'dev', 'lead_approved', ['pm', 'approve'], ['pm2', 'deny'], 'denied'],
  ['deny after approve', 'dev', 'lead_approved', ['pm', 'deny'], ['pm2', 'approve'], 'approved'],
  ['deny after cancel', 'dev', 'pending', ['lead', 'deny'], ['dev', 'cancel'], 'cancelled'],
  ['final PM approve after cancel', 'slead', 'pm_final_pending', ['spm', 'approve'], ['slead', 'cancel'], 'cancelled'],
  ['external request after cancel', 'sqa', 'pending', ['slead', 'approve'], ['sqa', 'cancel'], 'cancelled'],
  ['manual external approve after cancel', 'sqa', 'external_pending', ['slead', 'external-approve'], ['sqa', 'cancel'], 'cancelled'],
  ['two cancels', 'dev', 'pending', ['dev', 'cancel'], ['pm', 'cancel'], 'cancelled'],
  ['cancel after deny', 'dev', 'pending', ['dev', 'cancel'], ['lead', 'deny'], 'denied'],
];

for (const dates of [SINGLE, BATCH]) {
  const kind = dates.length > 1 ? 'range' : 'single day';
  for (const [name, owner, status, [whoA, actionA], [whoB, actionB], after] of CASES) {
    test(`${kind}: ${name}`, { skip }, async () => {
      const app = await createApp({ PTO_EXTERNAL_MANUAL_FALLBACK_VISIBLE: true });
      const request = await app.seed(owner, status, dates);
      let second;
      let mailsFromB;
      app.beforeNextWrite(async () => {
        second = await request.act(whoB, actionB);
        mailsFromB = app.mails.length;
      });
      const first = await request.act(whoA, actionA);

      assert.equal(second.statusCode, 200, second.body.error);
      assert.equal(first.statusCode, 409, first.body.error);
      assert.match(first.body.error, /no longer|already acted/);
      assert.equal(app.mails.length, mailsFromB, 'the losing action sends nothing');
      const rows = await app.rows();
      assert.deepEqual(rows.map((r) => r.status), dates.map(() => after));
    });
  }

  test(`${kind}: two deletes`, { skip }, async () => {
    const app = await createApp();
    const request = await app.seed('dev', 'cancelled', dates);
    let second;
    app.beforeNextWrite(async () => {
      second = await request.act('pm', 'delete');
    });
    const first = await request.act('dev', 'delete');
    assert.equal(second.statusCode, 200);
    assert.equal(first.statusCode, 409);
  });

  test(`${kind}: cancel still works if the request was just approved`, { skip }, async () => {
    const app = await createApp();
    const request = await app.seed('dev', 'pending', dates);
    app.beforeNextWrite(async () => {
      await request.act('lead', 'approve');
    });
    const res = await request.act('dev', 'cancel');
    assert.equal(res.statusCode, 200, res.body.error);
    assert.deepEqual((await app.rows()).map((r) => r.status), dates.map(() => 'cancelled'));
  });
}

test('range: one changed day stops the whole write', { skip }, async () => {
  for (const action of [['lead', 'approve'], ['lead', 'deny'], ['dev', 'cancel']]) {
    const app = await createApp();
    const request = await app.seed('dev', 'pending', BATCH);
    app.beforeNextWrite(() =>
      app.db.query(`UPDATE public.pto_entries SET status = 'cancelled' WHERE id = $1`, [
        request.ids[1],
      ]),
    );
    const res = await request.act(...action);
    assert.equal(res.statusCode, 409, action[1]);
    assert.deepEqual(
      (await app.rows()).map((r) => r.status),
      ['pending', 'cancelled', 'pending'],
    );
  }
});
