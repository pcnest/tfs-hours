const test = require('node:test');
const assert = require('node:assert/strict');
const {
  MAX_NEWLY_MISSING,
  findDeletedTasks,
  checkDeletedTasks,
  createStore,
  parseArgs,
} = require('../check-deleted-tasks');

// PGlite is not a committed dependency, so the database tests are optional.
let PGlite = null;
try {
  ({ PGlite } = require('@electric-sql/pglite'));
} catch {}

const ENV = { TFS_HOST: 'https://tfs.invalid', TFS_COLLECTION: 'C', TFS_PAT: 'dummy' };

function fakeFetch({ existing, single = {}, batchStatus = 200 }) {
  return async (url) => {
    const batch = /\?ids=([\d,]+)/.exec(url);
    if (batch) {
      const value = batch[1].split(',').map(Number).filter((id) => existing.includes(id));
      return { status: batchStatus, json: async () => ({ value: value.map((id) => ({ id })) }) };
    }
    const id = Number(/workitems\/(\d+)\?/.exec(url)[1]);
    return { status: single[id] ?? 404 };
  };
}

const task = (id, extra = {}) => ({ id, status: null, live: true, newest: null, ...extra });

function fakeStore(tasks) {
  const applied = [];
  return { applied, loadTasks: async () => tasks, applyPlan: async (p) => applied.push(p) };
}

test('only tasks that answer 404 count as deleted', async () => {
  const fetchFn = fakeFetch({ existing: [1], single: { 3: 200 } });
  assert.deepEqual(await findDeletedTasks([1, 2, 3], ENV, fetchFn), [2]);
});

test('unclear TFS answers stop the check', async () => {
  await assert.rejects(
    findDeletedTasks([1, 2], ENV, fakeFetch({ existing: [1], single: { 2: 401 } })),
    /HTTP 401/,
  );
  await assert.rejects(
    findDeletedTasks([1, 2], ENV, fakeFetch({ existing: [1], batchStatus: 503 })),
    /HTTP 503/,
  );
  await assert.rejects(
    findDeletedTasks([1, 2], ENV, fakeFetch({ existing: [] })),
    /none of the tasks/,
  );
});

test('a dry run changes nothing', async () => {
  const store = fakeStore([task(1), task(2)]);
  const result = await checkDeletedTasks({ store, findDeleted: async () => [2] });
  assert.equal(result.outcome, 'dry-run');
  assert.deepEqual(result.plan.archive, [2]);
  assert.equal(store.applied.length, 0);
});

test('too many newly missing tasks changes nothing unless allowed', async () => {
  const ids = Array.from({ length: MAX_NEWLY_MISSING + 1 }, (_, i) => i + 1);
  const store = fakeStore(ids.map((id) => task(id)));
  const options = { store, findDeleted: async () => ids, apply: true };

  assert.equal((await checkDeletedTasks(options)).outcome, 'too-many');
  assert.equal(store.applied.length, 0);
  assert.equal((await checkDeletedTasks({ ...options, allowMany: true })).outcome, 'applied');
  assert.equal(store.applied[0].archive.length, ids.length);
});

test('keep-before keeps older tasks, and kept tasks stay untouched', async () => {
  const store = fakeStore([
    task(1, { newest: new Date('2026-11-15T00:00:00Z') }),
    task(2, { newest: new Date('2026-12-15T00:00:00Z') }),
    task(3, { status: 'kept' }),
  ]);
  const { plan } = await checkDeletedTasks({
    store,
    findDeleted: async () => [1, 2, 3],
    keepBefore: parseArgs(['--keep-before', '2026-12-01']).keepBefore,
  });
  assert.deepEqual(plan.keep, [1]);
  assert.deepEqual(plan.archive, [2]);
  assert.equal(plan.newlyMissing, 2);
});

test('a task that comes back is restored, and an archived one is left alone', async () => {
  const store = fakeStore([
    task(1, { status: 'archived', live: false }),
    task(2, { status: 'archived', live: false }),
  ]);
  const { plan } = await checkDeletedTasks({ store, findDeleted: async () => [2] });
  assert.deepEqual(plan.restore, [1]);
  assert.deepEqual(plan.archive, []);
});

test(
  'archiving then restoring returns the same rows',
  { skip: PGlite ? false : 'PGlite is not installed' },
  async () => {
    const db = new PGlite();
    try {
      await db.exec(`
        CREATE TABLE public.tfs_task_hours_latest (
          task_id int PRIMARY KEY, task_title text, task_assigned_to text,
          task_changed_date timestamptz, task_actual_hours double precision);
        CREATE TABLE public.tfs_task_hours_snapshots (
          run_id bigint, snapshot_at timestamptz, task_id int, task_assigned_to text,
          task_changed_date timestamptz, task_actual_hours double precision,
          UNIQUE (task_id, task_changed_date));
        INSERT INTO public.tfs_task_hours_latest VALUES
          (1, 'one', 'A', '2026-12-02T01:02:03.456Z', 2.5),
          (2, 'two', 'B', '2026-12-03T00:00:00Z', 4);
        INSERT INTO public.tfs_task_hours_snapshots VALUES
          (7, now(), 1, 'A', '2026-12-01T00:00:00Z', 1.5),
          (8, now(), 1, 'A', '2026-12-02T01:02:03.456Z', 2.5),
          (8, now(), 2, 'B', '2026-12-03T00:00:00Z', 4);
      `);
      const dump = async () => ({
        latest: (await db.query('SELECT * FROM public.tfs_task_hours_latest ORDER BY task_id')).rows,
        snapshots: (
          await db.query(
            'SELECT * FROM public.tfs_task_hours_snapshots ORDER BY task_id, task_changed_date',
          )
        ).rows,
      });
      const before = await dump();
      const store = createStore(db);
      const run = (deleted) =>
        checkDeletedTasks({ store, findDeleted: async () => deleted, apply: true });

      assert.equal((await run([1])).outcome, 'applied');
      const after = await dump();
      assert.deepEqual(after.latest.map((r) => r.task_id), [2]);
      assert.deepEqual(after.snapshots.map((r) => r.task_id), [2]);

      assert.equal((await run([1])).outcome, 'nothing');

      assert.equal((await run([])).outcome, 'applied');
      assert.deepEqual(await dump(), before);
      assert.equal((await db.query('SELECT * FROM public.tfs_deleted_tasks')).rows.length, 0);
    } finally {
      await db.close();
    }
  },
);
