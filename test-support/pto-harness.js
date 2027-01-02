'use strict';

// Runs the real PTO route handlers, cut from server.js source, against an
// in-memory Postgres. Importing server.js would start the application and
// connect to the configured live database.
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const crypto = require('node:crypto');

// These tests are skipped when dev dependencies are not installed.
let PGlite = null;
try {
  ({ PGlite } = require('@electric-sql/pglite'));
} catch {
  /* skipped */
}

const ROOT = path.join(__dirname, '..');
const source = fs
  .readFileSync(path.join(ROOT, 'server.js'), 'utf8')
  .replace(/\r\n/g, '\n');

function slice(start, end) {
  const a = source.indexOf(start);
  const b = source.indexOf(end, a + start.length);
  if (a < 0 || b < 0) throw new Error(`server.js markers not found: ${start}`);
  return source.slice(a, b);
}

const SCRIPT = new vm.Script(
  [
    slice('// ---------- Helpers', '// ---------- Password helpers'),
    slice('function normIdentity(', 'function getReportingSelf('),
    slice('async function getApproverEmails(', 'async function getRoleEmails('),
    slice('function validateDateStr(', 'function validateHours('),
    slice('function validatePtoHours(', '// ---------- Offset / Make-up'),
    slice('// ---------- Individual PTO', '// ---------- PTO PDF receipt'),
  ].join('\n'),
);

const SCHEMA = `
  CREATE TABLE public.users (
    id serial PRIMARY KEY, email text, name text, role text, team text);
  CREATE TABLE public.pto_entries (
    id serial PRIMARY KEY, user_upn text, user_name text, entry_date date,
    hours numeric, day_part text, leave_type text, notes text,
    created_at timestamptz DEFAULT now(), status text, filer_role text,
    filer_team text, batch_id text, email_message_id text,
    approved_by_lead text, lead_actioned_at timestamptz,
    approved_by_pm text, pm_actioned_at timestamptz,
    final_approved_by_pm text, final_pm_actioned_at timestamptz,
    denied_by text, denied_at timestamptz, denial_note text,
    cancelled_by text, cancelled_at timestamptz, cancel_note text,
    external_requested_at timestamptz, external_requested_by text,
    external_request_recipients text, external_received_at timestamptz,
    external_received_by text, external_received_note text);
  CREATE TABLE public.public_holidays (holiday_date date, hours numeric);
  CREATE TABLE public.team_off_entries (entry_date date, hours numeric);
  CREATE TABLE public.pto_external_approval_tokens (
    token_hash text PRIMARY KEY, request_key text, pto_entry_id int,
    batch_id text, recipient_email text, expires_at timestamptz,
    used_at timestamptz, revoked_at timestamptz, action text, note text,
    created_at timestamptz DEFAULT now());
`;

const SPECIAL = 'Special';
const EXTERNAL = 'external@client.test';

// [key, role, team]
const PEOPLE = [
  ['admin', 'admin', 'Core'],
  ['pm', 'pm', 'Core'],
  ['pm2', 'pm', 'Core'],
  ['lead', 'lead', 'Core'],
  ['lead2', 'lead', 'Core'],
  ['dev', 'dev', 'Core'],
  ['qa', 'qa', 'Core'],
  ['ts', 'ts', 'Core'],
  ['newhire', null, 'Core'],
  ['spm', 'pm', SPECIAL],
  ['spm2', 'pm', SPECIAL],
  ['slead', 'lead', SPECIAL],
  ['slead2', 'lead', SPECIAL],
  ['sdev', 'dev', SPECIAL],
  ['sqa', 'qa', SPECIAL],
];

const email = (key) => `${key}@corp.test`;

let dbPromise;
async function database() {
  if (!dbPromise) {
    dbPromise = (async () => {
      const db = new PGlite();
      await db.exec(SCHEMA);
      return db;
    })();
  }
  return dbPromise;
}

/** A fresh app over an emptied database. */
async function createApp(options = {}) {
  const db = await database();
  await db.exec(
    'TRUNCATE public.users, public.pto_entries, public.pto_external_approval_tokens RESTART IDENTITY',
  );
  for (const [key, role, team] of PEOPLE) {
    await db.query(
      'INSERT INTO public.users (email, name, role, team) VALUES ($1, $2, $3, $4)',
      [email(key), `Name ${key}`, role, team],
    );
  }

  let onBegin = null;
  const query = async (sql, params) => {
    if (sql === 'BEGIN' && onBegin) {
      const hook = onBegin;
      onBegin = null;
      await hook();
    }
    return db.query(sql, params ? [...params] : undefined);
  };
  const pool = {
    query,
    connect: async () => ({ query, release() {} }),
  };

  const routes = {};
  const register =
    (method) =>
    (url, ...handlers) => {
      routes[`${method} ${url}`] = handlers;
    };
  const mails = [];
  const externalLinks = [];

  const context = {
    app: {
      get: register('get'),
      post: register('post'),
      patch: register('patch'),
      delete: register('delete'),
    },
    pool,
    crypto,
    console: { ...console, warn() {} },
    ...require(path.join(ROOT, 'leave-policy')),
    ...require(path.join(ROOT, 'missing-hours')),
    ...require(path.join(ROOT, 'pto-rules')),
    ...require(path.join(ROOT, 'pto-credits')),
    requireAuth: 'auth',
    requireLeadOrPm: 'leadOrPm',
    externalPtoRateLimit: () => 'rateLimit',
    PTO_APPROVAL_ENABLED: true,
    PTO_CREDITS_ENABLED: false,
    PTO_EXTERNAL_MANUAL_FALLBACK_VISIBLE: false,
    SPECIAL_PTO_WORKFLOW_TEAM: SPECIAL,
    SPECIAL_PTO_WORKFLOW_TEAM_KEY: SPECIAL.toLowerCase(),
    SPECIAL_PTO_EXTERNAL_APPROVER_CONTACTS: [
      { email: EXTERNAL, name: 'External' },
    ],
    EXTERNAL_PTO_TOKEN_TTL_DAYS: 14,
    PUBLIC_BASE_URL: 'https://app.test',
    BREVO_API_KEY: 'test',
    NOTIFY_FROM_EMAIL: 'noreply@corp.test',
    NOTIFY_FROM_NAME: 'Test',
    NOTIFY_CC_EMAIL: [],
    EXTRA_CC_EMAILS: [],
    MATERNITY_LEAVE_CALENDAR_DAYS: 14,
    process: { env: {} },
    REPORT_TZ_IANA: 'UTC',
    createMailTransporter: () => ({
      sendMail: async (mail) => void mails.push(mail),
    }),
    generatePtoPdf: async () => Buffer.from('pdf'),
    mergeCC: (...parts) => parts.flat().filter(Boolean),
    escapeEmailHtml: (v) => String(v ?? ''),
    fmtH: (v) => String(Number(v)),
    buildThreadIndex: () => 'thread',
    buildReplyThreadIndex: () => 'thread',
    buildPtoThreadHeaders: () => ({}),
    ...options,
  };
  vm.createContext(context);
  SCRIPT.runInContext(context);

  // The public external routes are registered outside the slices above
  for (const [action, decision] of [['approve', 'approved'], ['deny', 'denied']]) {
    routes['post /api/external/pto/:token/' + action] = [
      (req, res) => context.processExternalPtoDecision(req, res, decision),
    ];
  }

  // Notification emails are sent after the response, so let them finish.
  const settle = () => new Promise((resolve) => setTimeout(resolve, 60));

  async function call(route, who, { params = {}, body = {} } = {}) {
    const handlers = routes[route];
    if (!handlers) throw new Error(`no route ${route}`);
    const res = {
      statusCode: 200,
      status(code) {
        this.statusCode = code;
        return this;
      },
      json(payload) {
        this.body = JSON.parse(JSON.stringify(payload));
        return this;
      },
      set() {},
    };
    const person = who && PEOPLE.find(([key]) => key === who);
    const req = {
      params,
      body,
      query: {},
      get: () => '',
      ...(person
        ? {
            userEmail: email(who),
            userName: `Name ${who}`,
            userRole: person[1] || 'dev',
            userTeam: person[2],
          }
        : {}),
    };
    if (
      handlers.includes('leadOrPm') &&
      !['lead', 'pm'].includes(req.userRole)
    )
      return res.status(403).json({ ok: false, error: 'forbidden' });
    await handlers.at(-1)(req, res);
    return res;
  }

  const rows = async () =>
    (
      await db.query(
        'SELECT *, entry_date::text AS entry_date FROM public.pto_entries ORDER BY id',
      )
    ).rows;

  /** Files leave and returns the response. `target` defaults to the filer. */
  async function file(who, target = who, extra = {}) {
    const res = await call('post /api/pto', who, {
      body: {
        user_name: `Name ${target}`,
        user_upn: email(target),
        entry_date: '2099-03-02',
        ...extra,
      },
    });
    await settle();
    for (const mail of mails) {
      const token = String(mail.html).match(/external\/pto\/([\w-]+)/)?.[1];
      if (token && !externalLinks.includes(token)) externalLinks.push(token);
    }
    return res;
  }

  /** Inserts rows directly. Two or more dates make a batch. */
  async function seed(owner, status, dates = ['2099-03-02'], extra = {}) {
    const person = PEOPLE.find(([key]) => key === owner);
    const batchId = dates.length > 1 ? crypto.randomUUID() : null;
    const ids = [];
    for (const date of dates) {
      const row = {
        user_upn: email(owner),
        user_name: `Name ${owner}`,
        entry_date: date,
        hours: 8,
        leave_type: 'Personal',
        status,
        filer_role: person[1] || 'dev',
        filer_team: person[2],
        batch_id: batchId,
        ...extra,
      };
      const keys = Object.keys(row);
      const r = await db.query(
        `INSERT INTO public.pto_entries (${keys.join(', ')})
         VALUES (${keys.map((_, i) => `$${i + 1}`).join(', ')}) RETURNING id`,
        Object.values(row),
      );
      ids.push(r.rows[0].id);
    }
    // Route and params for an action on this request
    const target = (action) => {
      const base = batchId ? '/api/pto/batch/:batchId' : '/api/pto/:id';
      const params = batchId ? { batchId } : { id: String(ids[0]) };
      if (action === 'delete') return [`delete ${base}`, params];
      return [`patch ${base}/${action}`, params];
    };
    const act = async (who, action, body = { note: 'reason' }) => {
      const [route, params] = target(action);
      const res = await call(route, who, { params, body });
      await settle();
      return res;
    };
    return { ids, batchId, act };
  }

  return {
    call,
    db,
    externalLinks,
    file,
    mails,
    rows,
    seed,
    settle,
    /** Runs `fn` just before the next transaction begins. */
    beforeNextWrite(fn) {
      onBegin = fn;
    },
  };
}

module.exports = {
  createApp,
  email,
  EXTERNAL,
  skip: PGlite ? false : 'PGlite is not installed',
};
