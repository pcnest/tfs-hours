'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { createApp, email, EXTERNAL, skip } = require('../test-support/pto-harness');

const statuses = async (app) => (await app.rows()).map((r) => r.status);
const recipients = (app) => app.mails.map((m) => m.to);

const decideExternal = async (app, decision = 'approve') => {
  const res = await app.call(`post /api/external/pto/:token/${decision}`, null, {
    params: { token: app.externalLinks[0] },
    body: { note: 'ok' },
  });
  await app.settle();
  return res;
};

test('PM filing for another employee counts as PM approval', { skip }, async () => {
  for (const employee of ['dev', 'qa', 'ts', 'lead', 'pm2', 'sdev']) {
    const app = await createApp();
    const res = await app.file('pm', employee);
    assert.equal(res.statusCode, 201, `${employee}: ${res.body.error}`);
    const [row] = await app.rows();
    assert.equal(row.status, 'approved', employee);
    assert.equal(row.approved_by_pm, email('pm'), employee);
    assert.equal(row.filer_role, employee === 'pm2' ? 'pm' : employee.replace(/^s/, ''));
    assert.deepEqual(recipients(app), [email(employee)]);
    assert.equal(app.mails[0].cc[0], email('pm'));
    assert.match(app.mails[0].text, /Name pm filed this leave for you/);
  }
});

test('an employee with no role follows the dev path', { skip }, async () => {
  const app = await createApp();
  await app.file('pm', 'newhire');
  assert.equal((await app.rows())[0].filer_role, 'dev');
});

test('PM filing their own leave still needs another PM', { skip }, async () => {
  const app = await createApp();
  await app.file('pm');
  assert.deepEqual(await statuses(app), ['pending']);
  const id = String((await app.rows())[0].id);
  const own = await app.call('patch /api/pto/:id/approve', 'pm', { params: { id } });
  assert.equal(own.statusCode, 403);
  const other = await app.call('patch /api/pto/:id/approve', 'pm2', { params: { id } });
  assert.equal(other.statusCode, 200);
});

test('PM cannot file for an admin; admins are still auto-approved', { skip }, async () => {
  const app = await createApp();
  const blocked = await app.file('pm', 'admin');
  assert.equal(blocked.statusCode, 403);
  assert.deepEqual(await app.rows(), []);

  await app.file('admin');
  await app.file('admin', 'dev', { entry_date: '2099-03-03' });
  const rows = await app.rows();
  assert.deepEqual(rows.map((r) => [r.filer_role, r.status]), [
    ['admin', 'approved'],
    ['dev', 'approved'],
  ]);
});

test('PM on the special team: only the external approver is left', { skip }, async () => {
  for (const employee of ['sqa', 'slead', 'spm2']) {
    const app = await createApp();
    const res = await app.file('spm', employee, {
      entry_date: undefined,
      entry_date_from: '2099-03-02',
      entry_date_to: '2099-03-03',
    });
    assert.equal(res.statusCode, 201, res.body.error);
    assert.equal(res.body.submissionStatus, 'external_pending');
    let rows = await app.rows();
    assert.deepEqual(rows.map((r) => r.status), ['external_pending', 'external_pending']);
    assert.ok(rows.every((r) => r.approved_by_pm === email('spm')));
    assert.ok(rows.every((r) => r.external_request_recipients === EXTERNAL));
    // employee first (thread root), then the external approver
    assert.deepEqual(recipients(app), [email(employee), EXTERNAL]);
    assert.equal(app.mails[0].messageId, rows[0].email_message_id);

    const decided = await decideExternal(app);
    assert.equal(decided.statusCode, 200, decided.body.error);
    rows = await app.rows();
    assert.deepEqual(rows.map((r) => r.status), ['approved', 'approved'], employee);
  }
});

test('external approver can still deny a PM-filed request', { skip }, async () => {
  const app = await createApp();
  await app.file('spm', 'sqa');
  await decideExternal(app, 'deny');
  assert.deepEqual(await statuses(app), ['denied']);
});

test('manual external fallback finishes a PM-filed request', { skip }, async () => {
  for (const [employee, confirmer] of [['sqa', 'slead'], ['slead', 'slead2'], ['spm2', 'spm']]) {
    const app = await createApp({ PTO_EXTERNAL_MANUAL_FALLBACK_VISIBLE: true });
    await app.file('spm', employee);
    const id = String((await app.rows())[0].id);
    const res = await app.call('patch /api/pto/:id/external-approve', confirmer, { params: { id } });
    assert.equal(res.statusCode, 200, res.body.error);
    assert.deepEqual(await statuses(app), ['approved'], employee);
  }
});

test('PM from another team: special-team employee keeps their own path', { skip }, async () => {
  const app = await createApp();
  await app.file('pm', 'sqa');
  assert.deepEqual(await statuses(app), ['pending']);
  assert.equal((await app.rows())[0].approved_by_pm, null);
  assert.deepEqual(app.mails[0].to, email('slead') + ', ' + email('slead2'));
  assert.ok(app.mails[0].cc.includes(email('sqa')), 'employee is told');

  const id = String((await app.rows())[0].id);
  await app.call('patch /api/pto/:id/approve', 'slead', { params: { id } });
  await app.settle();
  app.externalLinks.push(
    app.mails.map((m) => String(m.html).match(/external\/pto\/([\w-]+)/)?.[1]).find(Boolean),
  );
  await decideExternal(app);
  assert.deepEqual(await statuses(app), ['lead_approved']);
});

test('PM filing is refused when external approval cannot be requested', { skip }, async () => {
  for (const options of [
    { SPECIAL_PTO_EXTERNAL_APPROVER_CONTACTS: [] },
    { BREVO_API_KEY: '' },
  ]) {
    const app = await createApp(options);
    const res = await app.file('spm', 'sqa');
    assert.equal(res.statusCode, 503);
    assert.deepEqual(await app.rows(), []);
  }
});

test('with the workflow off, filings are auto-approved', { skip }, async () => {
  const app = await createApp({ PTO_APPROVAL_ENABLED: false });
  await app.file('spm', 'sqa');
  await app.file('dev', 'dev', { entry_date: '2099-03-03' });
  assert.deepEqual(await statuses(app), ['approved', 'approved']);
});

test('PM-filed maternity leave is approved for the whole range', { skip }, async () => {
  const app = await createApp();
  const res = await app.file('pm', 'dev', { leave_type: 'Maternity' });
  assert.equal(res.statusCode, 201, res.body.error);
  const rows = await app.rows();
  assert.equal(rows.length, 10);
  assert.ok(rows.every((r) => r.status === 'approved' && r.approved_by_pm === email('pm')));
});

test('everyone but PM and admin files only for themselves', { skip }, async () => {
  for (const actor of ['lead', 'dev', 'qa', 'ts']) {
    const app = await createApp();
    const res = await app.file(actor, 'pm2');
    assert.equal(res.statusCode, 201, res.body.error);
    const [row] = await app.rows();
    assert.equal(row.user_upn, email(actor));
    assert.equal(row.user_name, `Name ${actor}`);
    assert.equal(row.filer_role, actor);
    assert.equal(row.status, 'pending');
    assert.equal(row.approved_by_pm, null);
  }
});

test('only PM and admin can delete other people\'s leave', { skip }, async () => {
  for (const dates of [['2099-03-02'], ['2099-03-02', '2099-03-03']]) {
    for (const actor of ['lead', 'dev', 'qa', 'ts']) {
      const app = await createApp();
      // Same display name as the actor, but someone else's email
      const other = await app.seed('pm2', 'cancelled', dates, {
        user_name: `Name ${actor}`,
      });
      assert.equal((await other.act(actor, 'delete')).statusCode, 403, actor);
      const own = await app.seed(actor, 'denied', dates);
      assert.equal((await own.act(actor, 'delete')).statusCode, 200, actor);
      assert.equal((await app.rows()).length, dates.length);
    }
    for (const actor of ['pm', 'admin']) {
      const app = await createApp();
      const other = await app.seed('dev', 'cancelled', dates);
      assert.equal((await other.act(actor, 'delete')).statusCode, 200, actor);
      assert.deepEqual(await app.rows(), []);
    }
  }
});

test('only cancelled or denied leave can be deleted', { skip }, async () => {
  for (const dates of [['2099-03-02'], ['2099-03-02', '2099-03-03']]) {
    for (const status of ['pending', 'approved', 'external_pending']) {
      const app = await createApp();
      const request = await app.seed('dev', status, dates);
      assert.equal((await request.act('pm', 'delete')).statusCode, 400, status);
      assert.equal((await app.rows()).length, dates.length);
    }
  }
});

test('the external approver gets the link even if other steps fail', { skip }, async () => {
  const sent = [];
  const failures = {
    'employee notice fails': {
      createMailTransporter: () => ({
        sendMail: async (mail) => {
          if (mail.to !== EXTERNAL) throw new Error('mail down');
          sent.push(mail.to);
        },
      }),
    },
    'PDF fails': {
      generatePtoPdf: async () => {
        throw new Error('pdf broke');
      },
      createMailTransporter: () => ({
        sendMail: async (mail) => void sent.push(mail.to),
      }),
    },
  };
  for (const [name, options] of Object.entries(failures)) {
    sent.length = 0;
    const app = await createApp({ ...options, console: { ...console, error() {} } });
    const res = await app.file('spm', 'sqa');
    assert.equal(res.statusCode, 201, name);
    assert.deepEqual(sent, [EXTERNAL], name);
  }
});

test('PM-filed approvals copy the team\'s leads and the extra CC list', { skip }, async () => {
  const extra = 'hr@corp.test';
  const leads = [email('lead'), email('lead2')];
  const cases = [
    ['dev', leads],
    ['qa', leads],
    ['lead', [email('lead2')]], // not the employee a second time
    ['ts', []],
    ['pm2', []],
    ['sdev', [email('slead'), email('slead2')]],
  ];
  for (const [employee, expected] of cases) {
    const app = await createApp({ EXTRA_CC_EMAILS: [extra] });
    await app.file('pm', employee);
    assert.deepEqual(app.mails[0].cc, [email('pm'), ...expected, extra], employee);
  }
});

test('other filings do not copy the leads or the extra CC list', { skip }, async () => {
  for (const [who, target] of [['admin', 'dev'], ['admin', 'admin']]) {
    const app = await createApp({ EXTRA_CC_EMAILS: ['hr@corp.test'] });
    await app.file(who, target);
    assert.deepEqual(app.mails[0].cc, who === target ? [] : [email(who)]);
  }
});
