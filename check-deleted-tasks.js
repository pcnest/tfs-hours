'use strict';

// Stops counting hours from tasks that were deleted in TFS. The sync only adds
// and updates, so this moves a deleted task's rows into an archive table, and
// puts them back if TFS returns the task again.
//
//   node check-deleted-tasks.js            list what would change
//   node check-deleted-tasks.js --apply    make the changes
//     --allow-many             allow more than 20 newly missing tasks
//     --keep-before YYYY-MM-DD keep counting tasks whose entries are all older

const fs = require('node:fs');
const path = require('node:path');

const MAX_NEWLY_MISSING = 20;
const BATCH_SIZE = 200;
const LOG_PATH = path.join(__dirname, 'agent', 'deleted-tasks.log');

const SNAPSHOTS = 'public.tfs_task_hours_snapshots';
const LATEST = 'public.tfs_task_hours_latest';
const RECORDS = 'public.tfs_deleted_tasks';
const ARCHIVE = 'public.tfs_deleted_task_rows';

// ---------- TFS ----------

// Returns the IDs TFS reports as deleted. Anything unclear throws, because a
// wrong answer here would remove real hours.
async function findDeletedTasks(ids, env, fetchFn = fetch) {
  for (const name of ['TFS_HOST', 'TFS_COLLECTION', 'TFS_PAT']) {
    if (!env[name]) throw new Error(`Missing env var: ${name}`);
  }
  let root = env.TFS_HOST.replace(/\/+$/, '');
  if (!/\/tfs$/i.test(root)) root += '/tfs';
  const base = `${root}/${env.TFS_COLLECTION}/_apis/wit/workitems`;
  const version = env.API_VERSION || '2.0';
  const headers = {
    Authorization: `Basic ${Buffer.from(`:${env.TFS_PAT}`).toString('base64')}`,
  };

  const notReturned = [];
  let returned = 0;
  for (let i = 0; i < ids.length; i += BATCH_SIZE) {
    const chunk = ids.slice(i, i + BATCH_SIZE);
    const res = await fetchFn(
      `${base}?ids=${chunk.join(',')}&errorPolicy=omit&fields=System.Id&api-version=${version}`,
      { headers },
    );
    if (res.status !== 200) throw new Error(`TFS batch lookup: HTTP ${res.status}`);
    const body = await res.json();
    if (!Array.isArray(body?.value)) throw new Error('TFS batch lookup: unexpected reply');
    const found = new Set(body.value.filter(Boolean).map((w) => Number(w.id)));
    returned += found.size;
    notReturned.push(...chunk.filter((id) => !found.has(id)));
  }
  if (ids.length && !returned) {
    throw new Error('TFS returned none of the tasks; check access and settings');
  }

  const deleted = [];
  for (const id of notReturned) {
    const res = await fetchFn(`${base}/${id}?api-version=${version}`, { headers });
    if (res.status === 404) deleted.push(id);
    else if (res.status !== 200) throw new Error(`TFS lookup of ${id}: HTTP ${res.status}`);
  }
  return deleted;
}

// ---------- Decisions ----------

// tasks: [{ id, status: 'archived' | 'kept' | null, live, newest: Date | null }]
function planChanges(tasks, deletedIds, { keepBefore = null } = {}) {
  const deleted = new Set(deletedIds);
  const plan = { archive: [], keep: [], restore: [], forget: [], newlyMissing: 0 };
  for (const task of tasks) {
    if (!deleted.has(task.id)) {
      if (task.status === 'archived') plan.restore.push(task.id);
      else if (task.status === 'kept') plan.forget.push(task.id);
      continue;
    }
    if (task.status === 'kept' || !task.live) continue;
    if (!task.status) {
      plan.newlyMissing += 1;
      if (keepBefore && task.newest && task.newest < keepBefore) {
        plan.keep.push(task.id);
        continue;
      }
    }
    plan.archive.push(task.id);
  }
  return plan;
}

async function checkDeletedTasks({
  store,
  findDeleted,
  apply = false,
  allowMany = false,
  keepBefore = null,
}) {
  const tasks = await store.loadTasks();
  const deleted = await findDeleted(tasks.map((t) => t.id));
  const plan = planChanges(tasks, deleted, { keepBefore });
  const changes =
    plan.archive.length + plan.keep.length + plan.restore.length + plan.forget.length;

  let outcome = 'dry-run';
  if (plan.newlyMissing > MAX_NEWLY_MISSING && !allowMany) outcome = 'too-many';
  else if (!changes) outcome = 'nothing';
  else if (apply) {
    await store.applyPlan(plan);
    outcome = 'applied';
  }
  return { outcome, checked: tasks.length, plan };
}

// ---------- Database ----------

// db is one connection with query(text, params), so transactions work.
function createStore(db) {
  const rows = async (text, params) => (await db.query(text, params)).rows;
  const hasRecords = async () =>
    Boolean((await rows(`SELECT to_regclass('${RECORDS}') AS t`))[0].t);

  async function loadTasks() {
    const recorded = (await hasRecords())
      ? `SELECT task_id, status, false AS live, NULL::timestamptz AS d FROM ${RECORDS}`
      : `SELECT NULL::int, NULL::text, false, NULL::timestamptz WHERE false`;
    const found = await rows(`
      SELECT task_id AS id, max(status) AS status, bool_or(live) AS live, max(d) AS newest
      FROM (
        SELECT task_id, NULL::text AS status, true AS live, task_changed_date AS d FROM ${SNAPSHOTS}
        UNION ALL
        SELECT task_id, NULL::text, true, task_changed_date FROM ${LATEST}
        UNION ALL
        ${recorded}
      ) t
      GROUP BY task_id
      ORDER BY task_id`);
    return found.map((t) => ({ ...t, id: Number(t.id) }));
  }

  // Saved entries of the given tasks, for the listing.
  async function describe(ids) {
    return rows(
      `SELECT s.task_id, l.task_title AS title, s.task_assigned_to AS person,
              s.task_actual_hours AS hours, s.task_changed_date AS changed
       FROM ${SNAPSHOTS} s LEFT JOIN ${LATEST} l USING (task_id)
       WHERE s.task_id = ANY($1::int[]) AND COALESCE(s.task_actual_hours, 0) <> 0
       ORDER BY s.task_assigned_to, s.task_changed_date`,
      [ids],
    );
  }

  async function applyPlan(plan) {
    await db.query('BEGIN');
    try {
      await db.query(`
        CREATE TABLE IF NOT EXISTS ${RECORDS} (
          task_id     int PRIMARY KEY,
          status      text NOT NULL CHECK (status IN ('archived','kept')),
          detected_at timestamptz NOT NULL DEFAULT now()
        )`);
      await db.query(`
        CREATE TABLE IF NOT EXISTS ${ARCHIVE} (
          task_id      int NOT NULL,
          source_table text NOT NULL,
          row_data     jsonb NOT NULL,
          archived_at  timestamptz NOT NULL DEFAULT now()
        )`);

      for (const table of [SNAPSHOTS, LATEST]) {
        if (plan.archive.length) {
          await db.query(
            `WITH moved AS (DELETE FROM ${table} WHERE task_id = ANY($1::int[]) RETURNING *)
             INSERT INTO ${ARCHIVE} (task_id, source_table, row_data)
             SELECT m.task_id, '${table}', to_jsonb(m) FROM moved m`,
            [plan.archive],
          );
        }
        if (plan.restore.length) {
          await db.query(
            `INSERT INTO ${table}
             SELECT r.* FROM ${ARCHIVE} a,
               LATERAL jsonb_populate_record(NULL::${table}, a.row_data) r
             WHERE a.source_table = '${table}' AND a.task_id = ANY($1::int[])
             ON CONFLICT DO NOTHING`,
            [plan.restore],
          );
        }
      }

      for (const [status, ids] of [['archived', plan.archive], ['kept', plan.keep]]) {
        if (!ids.length) continue;
        await db.query(
          `INSERT INTO ${RECORDS} (task_id, status)
           SELECT unnest($1::int[]), $2
           ON CONFLICT (task_id) DO UPDATE SET status = EXCLUDED.status`,
          [ids, status],
        );
      }

      const done = [...plan.restore, ...plan.forget];
      if (done.length) {
        await db.query(`DELETE FROM ${ARCHIVE} WHERE task_id = ANY($1::int[])`, [done]);
        await db.query(`DELETE FROM ${RECORDS} WHERE task_id = ANY($1::int[])`, [done]);
      }
      await db.query('COMMIT');
    } catch (e) {
      await db.query('ROLLBACK');
      throw e;
    }
  }

  return { loadTasks, describe, applyPlan };
}

// ---------- Command line ----------

function parseArgs(argv) {
  const options = { apply: false, allowMany: false, keepBefore: null };
  for (let i = 0; i < argv.length; i += 1) {
    if (argv[i] === '--apply') options.apply = true;
    else if (argv[i] === '--allow-many') options.allowMany = true;
    else if (argv[i] === '--keep-before') {
      const value = argv[(i += 1)] || '';
      const date = new Date(`${value}T00:00:00Z`);
      if (!/^\d{4}-\d{2}-\d{2}$/.test(value) || Number.isNaN(date.getTime())) {
        throw new Error('--keep-before needs a date as YYYY-MM-DD');
      }
      options.keepBefore = date;
    } else throw new Error(`Unknown option: ${argv[i]}`);
  }
  return options;
}

function log(message) {
  console.log(message);
  try {
    fs.appendFileSync(LOG_PATH, `${new Date().toISOString()} ${message}\n`);
  } catch (e) {
    console.warn(`Could not write ${LOG_PATH}: ${e.message}`);
  }
}

async function main() {
  require('dotenv').config({ path: path.join(__dirname, '.env'), quiet: true });
  const { Client } = require('pg');
  const options = parseArgs(process.argv.slice(2));
  if (!process.env.DATABASE_URL) throw new Error('Missing env var: DATABASE_URL');

  const db = new Client({
    connectionString: process.env.DATABASE_URL,
    ssl: process.env.PGSSLMODE === 'disable' ? false : { rejectUnauthorized: false },
  });
  await db.connect();
  try {
    const store = createStore(db);
    const result = await checkDeletedTasks({
      ...options,
      store,
      findDeleted: (ids) => findDeletedTasks(ids, process.env),
    });
    const { plan, outcome } = result;
    const listed = [...plan.archive, ...plan.keep];

    if (outcome !== 'applied' && listed.length) {
      const zone = process.env.REPORT_TZ_IANA || 'UTC';
      const entries = await store.describe(listed);
      console.table(
        entries.map((e) => ({
          action: plan.keep.includes(e.task_id) ? 'keep' : 'archive',
          person: e.person,
          task: e.task_id,
          date: e.changed?.toLocaleDateString('en-CA', { timeZone: zone }),
          hours: e.hours,
          title: String(e.title || '').slice(0, 60),
        })),
      );
    }

    const summary =
      `checked ${result.checked}: archive [${plan.archive}], keep [${plan.keep}], ` +
      `restore [${plan.restore}], forget [${plan.forget}]`;
    if (outcome === 'applied') log(`APPLIED ${summary}`);
    else if (outcome === 'too-many') {
      log(
        `STOPPED, nothing changed: ${plan.newlyMissing} newly missing tasks is more than ` +
          `${MAX_NEWLY_MISSING}. Review with a dry run, then use --allow-many. ${summary}`,
      );
      process.exitCode = 2;
    } else if (outcome === 'dry-run') console.log(`DRY RUN, nothing changed. ${summary}`);
    else console.log(`No deleted tasks to handle (checked ${result.checked}).`);
  } finally {
    await db.end();
  }
}

if (require.main === module) {
  main().catch((e) => {
    log(`ERROR, nothing changed: ${e.message}`);
    process.exitCode = 1;
  });
}

module.exports = {
  MAX_NEWLY_MISSING,
  findDeletedTasks,
  planChanges,
  checkDeletedTasks,
  createStore,
  parseArgs,
};
