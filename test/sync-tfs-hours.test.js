const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { spawnSync } = require('node:child_process');

const SCRIPT = path.join(__dirname, '..', 'agent', 'sync-tfs-hours.ps1');
const MINUTE = 60_000;

// Stands in for TFS and the sync endpoint. A function takes precedence over the
// cmdlet of the same name, so the script never reaches the network.
const FAKE_REST = String.raw`
function Invoke-RestMethod {
  param($Method, $Uri, $Headers, $ContentType, $Body)
  $now = [DateTime]::UtcNow
  if ($Uri -like '*/wiql?*') {
    Set-Content -Path $env:FAKE_WIQL_TIME -Value $now.ToString('o')
    if ($env:FAKE_CASE -eq 'no-tasks') { return [pscustomobject]@{ workItems = @() } }
    if ($env:FAKE_CASE -eq 'one-task') { return [pscustomobject]@{ workItems = @([pscustomobject]@{ id = 101 }) } }
    return [pscustomobject]@{ workItems = @([pscustomobject]@{ id = 101 }, [pscustomobject]@{ id = 102 }) }
  }
  $offset = if ($env:FAKE_CASE -eq 'seen-before-start') { -10 } else { 0.5 }
  $changed = $now.AddMinutes($offset).ToString('o')
  if ($Uri -like '*/updates?*') {
    $fields = @{ 'System.ChangedDate' = @{ newValue = $changed } }
    if ($env:FAKE_CASE -ne 'no-new-hours') {
      $fields['SupplyPro.SPApplication.Task.ActualHours'] = @{ newValue = 2 }
    }
    return @{ value = @(@{ rev = 2; fields = $fields }) } | ConvertTo-Json -Depth 10 | ConvertFrom-Json
  }
  if ($Uri -like '*/workitems?ids=*') {
    $ids = [regex]::Match($Uri, 'ids=([\d,]+)').Groups[1].Value -split ','
    $items = @($ids | ForEach-Object {
      @{ id = [int]$_; relations = @(); fields = @{ 'System.ChangedDate' = $changed; 'System.Title' = 'Task' } }
    })
    return @{ value = $items } | ConvertTo-Json -Depth 10 | ConvertFrom-Json
  }
  if ($Uri -eq $env:SYNC_URL) {
    return [pscustomobject]@{ ok = ($env:FAKE_CASE -ne 'rejected'); runId = 1 }
  }
  throw "Unexpected URL: $Uri"
}
`;

// Runs a copy of the agent in a temp folder, because it keeps last_sync.json
// next to itself and the real watermark must not change.
function runAgent(fakeCase) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'sync-hours-'));
  try {
    const script = path.join(dir, 'sync-tfs-hours.ps1');
    const statePath = path.join(dir, 'last_sync.json');
    const wiqlTimePath = path.join(dir, 'wiql-time.txt');
    const previous = new Date(Date.now() - 60 * MINUTE).toISOString();
    fs.copyFileSync(SCRIPT, script);
    fs.writeFileSync(statePath, JSON.stringify({ lastSyncUtc: previous }));

    const command = `${FAKE_REST}\n& '${script.replaceAll("'", "''")}'\nexit $LASTEXITCODE`;
    const result = spawnSync(
      'pwsh',
      ['-NoLogo', '-NoProfile', '-NonInteractive', '-Command', command],
      {
        encoding: 'utf8',
        env: {
          ...process.env,
          TFS_HOST: 'https://tfs.invalid',
          TFS_COLLECTION: 'Collection',
          TFS_PROJECT: 'Project',
          TFS_PAT: 'dummy',
          SYNC_URL: 'https://app.invalid/api/tfs-hours-sync',
          SYNC_API_KEY: 'dummy',
          API_VERSION: '2.0',
          SINCE_DAYS: '7',
          FAKE_CASE: fakeCase,
          FAKE_WIQL_TIME: wiqlTimePath,
        },
      },
    );

    const state = fs.readFileSync(statePath, 'utf8').replace(/^\uFEFF/, '');
    return {
      status: result.status,
      output: [result.stdout, result.stderr].filter(Boolean).join('\n'),
      previous: Date.parse(previous),
      watermark: Date.parse(JSON.parse(state).lastSyncUtc),
      queriedAt: Date.parse(fs.readFileSync(wiqlTimePath, 'utf8').trim()),
    };
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

// Saves made after the TFS query must still be ahead of the watermark.
function assertWatermarkAtRunStart(run) {
  assert.equal(run.status, 0, run.output);
  assert.ok(
    run.watermark <= run.queriedAt - 5 * MINUTE,
    `watermark is ${(run.queriedAt - run.watermark) / 1000}s before the query, expected at least 300s`,
  );
  assert.ok(run.watermark > run.queriedAt - 6 * MINUTE, run.output);
}

test('hours agent keeps the watermark at run start when no tasks changed', () => {
  assertWatermarkAtRunStart(runAgent('no-tasks'));
});

test('hours agent keeps the watermark at run start when there are no new hours', () => {
  assertWatermarkAtRunStart(runAgent('no-new-hours'));
});

test('hours agent does not move the watermark past run start after an upload', () => {
  assertWatermarkAtRunStart(runAgent('seen-after-start'));
});

test('hours agent keeps the max-seen watermark when it is older than run start', () => {
  const run = runAgent('seen-before-start');
  assert.equal(run.status, 0, run.output);
  const age = (run.queriedAt - run.watermark) / MINUTE;
  assert.ok(age > 14.9 && age < 15.1, `watermark age was ${age} minutes`);
});

test('hours agent leaves the watermark alone when the upload is rejected', () => {
  const run = runAgent('rejected');
  assert.equal(run.status, 1, run.output);
  assert.equal(run.watermark, run.previous);
});

test('hours agent uploads the hours when exactly one task changed', () => {
  const run = runAgent('one-task');
  assert.equal(run.status, 0, run.output);
  assert.match(run.output, /Posting rows: 1 ->/);
});
