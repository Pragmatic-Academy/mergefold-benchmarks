// One benchmark scenario, run in the `tools` container (run.sh starts it):
//
//   1. resets Postgres's statistics and checkpoints;
//   2. starts the samplers: pg_stat_activity and Bull's queue lengths every
//      100 ms, every container's cgroup CPU counters every second;
//   3. starts --batches batches of --batch-size runs, --interval seconds apart
//      (start to start), each by POSTing to the workflow's webhook, every
//      request of a batch at once over --sockets keep-alive connections.
//      With --bursts N, a batch is N bursts of batch-size / N runs,
//      --burst-interval seconds apart (start to start), each run still its
//      own request. With --after-done true, the next batch starts --interval
//      seconds after every run of the one before has stopped, instead;
//   4. waits until every run's execution has stopped;
//   5. reads every execution back and works out latencies, hops, per-step
//      times and the correctness checks, and writes them all to --out as JSON.
//
//   node scripts/scenario.js --label "..." --out results/x.json \
//     [--batches 3] [--batch-size 10000] [--interval 5] [--sockets 256]
//     [--bursts 1] [--burst-interval 1] [--after-done false]
//
// Container ids for the cgroup readings come from CG_<NAME> variables
// (CG_postgres, CG_engine, ...), as run.sh sets them.
//
// SHAPE=parallel reads and checks the a -> [b, c] -> join -> d workflow
// (workflow/parallel-state.json) instead of the chain step1..step4.
const http = require('http');
const fs = require('fs');
const { Client } = require('pg');
const Redis = require('ioredis');
const { parse: parseFlatted } = require('flatted');

const PARALLEL = process.env.SHAPE === 'parallel';
// The Code nodes, each one a step that sleeps 10 ms; the parallel workflow's
// Merge node, `join`, is read too but isn't a step.
const STEPS = PARALLEL ? ['a', 'b', 'c', 'd'] : ['step1', 'step2', 'step3', 'step4'];
const LAST = STEPS[STEPS.length - 1];
const JOIN = 'join';

// ---------------------------------------------------------------- options
const opts = {
  batches: 3, 'batch-size': 10000, interval: 5, sockets: 256, label: '', out: '',
  bursts: 1, 'burst-interval': 1, 'after-done': 'false',
};
for (let i = 2; i < process.argv.length; i += 2) {
  const key = process.argv[i].replace(/^--/, '');
  const val = process.argv[i + 1];
  opts[key] = typeof opts[key] === 'number' ? Number(val) : val;
}
const totalRuns = opts.batches * opts['batch-size'];
const burstSize = opts['batch-size'] / opts.bursts;
if (!Number.isInteger(burstSize)) throw new Error('--batch-size must be a multiple of --bursts');
const afterDone = opts['after-done'] === 'true';
const engineUrl = new URL(PARALLEL ? '/webhook/parallel' : '/webhook/chain4', process.env.ENGINE_URL || 'http://engine:5678');
const log = (...a) => console.error(`[${new Date().toISOString()}]`, ...a);

// ---------------------------------------------------------------- helpers
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
function pct(sorted, p) {
  if (!sorted.length) return null;
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[idx];
}
const r1 = (x) => (x == null ? null : Math.round(x * 10) / 10);
const r2 = (x) => (x == null ? null : Math.round(x * 100) / 100);
function stats(values) {
  const s = values.filter((v) => v != null && !Number.isNaN(v)).sort((a, b) => a - b);
  if (!s.length) return null;
  const mean = s.reduce((a, b) => a + b, 0) / s.length;
  return { n: s.length, mean: r2(mean), p50: r2(pct(s, 50)), p90: r2(pct(s, 90)), p99: r2(pct(s, 99)), max: r2(s[s.length - 1]), min: r2(s[0]) };
}

function cgroupIds() {
  const ids = {};
  for (const [k, v] of Object.entries(process.env)) if (k.startsWith('CG_') && v) ids[k.slice(3)] = v;
  // This container's own, the load generator's: "0::/docker/<id>".
  try {
    const m = fs.readFileSync('/proc/self/cgroup', 'utf8').match(/docker\/([0-9a-f]{64})/);
    if (m) ids.loadgen = m[1];
  } catch {}
  return ids;
}
function readCpuStat(id) {
  try {
    const text = fs.readFileSync(`/hostcg/docker/${id}/cpu.stat`, 'utf8');
    const o = {};
    for (const line of text.trim().split('\n')) {
      const [k, v] = line.split(' ');
      o[k] = Number(v);
    }
    return o;
  } catch {
    return null;
  }
}
// Each container's memory in bytes: cgroup memory.current, and memory.stat's
// anon, file and shmem.
function memSnapshot(ids) {
  const snap = { t: Date.now() };
  for (const [name, id] of Object.entries(ids)) {
    try {
      const m = { current: Number(fs.readFileSync(`/hostcg/docker/${id}/memory.current`, 'utf8').trim()) };
      for (const line of fs.readFileSync(`/hostcg/docker/${id}/memory.stat`, 'utf8').trim().split('\n')) {
        const [k, v] = line.split(' ');
        if (k === 'anon' || k === 'file' || k === 'shmem') m[k] = Number(v);
      }
      snap[name] = m;
    } catch {}
  }
  return snap;
}
// Mean and peak of each container's memory over the samples, in MB.
function memoryOf(snaps) {
  const out = {};
  for (const s of snaps) {
    for (const [name, m] of Object.entries(s)) {
      if (name === 't') continue;
      const o = (out[name] ??= { samples: 0, sum: {}, peak: {} });
      o.samples++;
      for (const [k, v] of Object.entries(m)) {
        o.sum[k] = (o.sum[k] ?? 0) + v;
        o.peak[k] = Math.max(o.peak[k] ?? 0, v);
      }
    }
  }
  return Object.fromEntries(Object.entries(out).map(([name, o]) => [name, Object.fromEntries([
    ['samples', o.samples],
    ...Object.keys(o.sum).flatMap((k) => [[`${k}_mean_mb`, r1(o.sum[k] / o.samples / 1048576)], [`${k}_peak_mb`, r1(o.peak[k] / 1048576)]]),
  ])]));
}
function cpuSnapshot(ids) {
  const snap = { t: Date.now() };
  for (const [name, id] of Object.entries(ids)) snap[name] = readCpuStat(id);
  return snap;
}

// ---------------------------------------------------------------- samplers
async function startSamplers(ids) {
  const pg = new Client({ application_name: 'bench-sampler' });
  await pg.connect();
  const redis = new Redis({ host: process.env.REDIS_HOST || 'redis', lazyConnect: false });
  const samples = { activity: [], queue: [], cpu: [], mem: [] };
  let stop = false;

  const activityLoop = (async () => {
    while (!stop) {
      const t = Date.now();
      try {
        const { rows } = await pg.query(`
          select coalesce(wait_event_type || ':' || wait_event, 'CPU') as w, count(*)::int as n
          from pg_stat_activity
          where state = 'active' and backend_type = 'client backend' and pid <> pg_backend_pid()
          group by 1`);
        const o = {};
        for (const r of rows) o[r.w] = r.n;
        samples.activity.push({ t, ...o });
        const [[, active], [, wait], [, delayed], [, prio]] = await redis
          .pipeline()
          .llen('bull:jobs:active')
          .llen('bull:jobs:wait')
          .zcard('bull:jobs:delayed')
          .zcard('bull:jobs:priority')
          .exec();
        samples.queue.push({ t, active, wait, delayed, prio });
      } catch (e) {
        log('sampler error', e.message);
      }
      const spent = Date.now() - t;
      await sleep(Math.max(0, 100 - spent));
    }
  })();

  const cpuLoop = (async () => {
    while (!stop) {
      samples.cpu.push(cpuSnapshot(ids));
      samples.mem.push(memSnapshot(ids));
      await sleep(1000);
    }
  })();

  return async () => {
    stop = true;
    await Promise.all([activityLoop, cpuLoop]);
    await pg.end();
    redis.disconnect();
    return samples;
  };
}

// ---------------------------------------------------------------- load
function post(agent, body) {
  return new Promise((resolve) => {
    const sent = Date.now();
    const req = http.request(
      { host: engineUrl.hostname, port: engineUrl.port, path: engineUrl.pathname, method: 'POST', agent,
        headers: { 'content-type': 'application/json', 'content-length': Buffer.byteLength(body) } },
      (res) => {
        res.resume();
        res.on('end', () => resolve({ sent, done: Date.now(), status: res.statusCode }));
      },
    );
    req.on('error', (e) => resolve({ sent, done: Date.now(), status: 0, error: e.message }));
    req.setTimeout(120000, () => req.destroy(new Error('timeout')));
    req.end(body);
  });
}

// A batch: --bursts bursts of burstSize runs, --burst-interval seconds apart,
// each run its own request. A burst doesn't wait for the one before to be
// answered. Run b<batch>-<i> belongs to burst floor(i / burstSize), and its
// latency counts from that burst's start (burst_starts).
async function fireBatch(agent, b, origin) {
  const start = Date.now();
  const promises = [];
  const burstStarts = [];
  for (let k = 0; k < opts.bursts; k++) {
    await sleep(Math.max(0, start + k * opts['burst-interval'] * 1000 - Date.now()));
    burstStarts.push(Date.now());
    if (opts.bursts > 1) log(`round ${b + 1}: burst ${k + 1} of ${burstSize} runs`);
    for (let i = k * burstSize; i < (k + 1) * burstSize; i++) {
      promises.push(post(agent, JSON.stringify({ run: `b${b}-${i}` })));
    }
  }
  const results = await Promise.all(promises);
  const done = Date.now();
  const failed = results.filter((r) => r.status !== 200);
  const resp = results.map((r) => r.done - start).sort((a, b) => a - b);
  return {
    batch: b,
    start,
    burst_starts: burstStarts,
    start_offset_ms: start - origin,
    submitted_ms: done - start,
    failed: failed.length,
    errors: [...new Set(failed.map((f) => f.error || `HTTP ${f.status}`))].slice(0, 5),
    response_ms: { p50: pct(resp, 50), p99: pct(resp, 99), max: resp[resp.length - 1] },
  };
}

// ---------------------------------------------------------------- main
(async () => {
  const ids = cgroupIds();
  const pg = new Client({ application_name: 'bench-control' });
  await pg.connect();

  const before = await pg.query(`select count(*)::int as n from execution_entity`);
  const firstId = (await pg.query(`select coalesce(max(id), 0)::int as m from execution_entity`)).rows[0].m;
  log(`executions before: ${before.rows[0].n}; runs to start: ${totalRuns}`);

  // As the other engines' rounds do: statistics for the planner first.
  if (process.env.ANALYZE === 'true') {
    await pg.query('vacuum analyze');
    log('vacuum analyze done');
  }
  await pg.query('checkpoint');
  await pg.query('select pg_stat_statements_reset()');
  await pg.query('select pg_stat_reset()');
  await pg.query("select pg_stat_reset_shared('wal')");
  const dbBefore = (await pg.query(`select xact_commit, xact_rollback, tup_inserted, tup_updated, tup_deleted from pg_stat_database where datname = current_database()`)).rows[0];
  const walBefore = (await pg.query(`select wal_bytes, wal_records from pg_stat_wal`)).rows[0];

  const stopSamplers = await startSamplers(ids);
  const cpuStart = cpuSnapshot(ids);

  const agent = new http.Agent({ keepAlive: true, maxSockets: opts.sockets });
  const origin = Date.now() + 200;
  const batches = [];
  // Waits until `target` executions have stopped, or nothing moves for 120 s.
  const waitStopped = async (target) => {
    let last = -1, lastChange = Date.now(), stopped = 0;
    for (;;) {
      const { rows } = await pg.query(
        `select count(*) filter (where "stoppedAt" is not null)::int as stopped, count(*)::int as created
         from execution_entity where id > $1`, [firstId]);
      stopped = rows[0].stopped;
      if (stopped !== last) { last = stopped; lastChange = Date.now(); }
      if (stopped >= target && rows[0].created >= target) return stopped;
      if (Date.now() - lastChange > 120000) { log(`no progress for 120 s: ${stopped} stopped of ${rows[0].created}`); return stopped; }
      await sleep(250);
    }
  };
  if (afterDone) {
    // Each batch once the one before has stopped, then --interval s.
    for (let b = 0; b < opts.batches; b++) {
      if (b > 0) await sleep(opts.interval * 1000);
      log(`round ${b + 1}: starting ${opts['batch-size']} runs, ${opts.bursts} bursts`);
      batches[b] = await fireBatch(agent, b, origin);
      log(`round ${b + 1}: submitted in ${batches[b].submitted_ms} ms, ${batches[b].failed} failed`);
      await waitStopped((b + 1) * opts['batch-size']);
      log(`round ${b + 1}: all stopped`);
    }
  } else {
    const batchPromises = [];
    for (let b = 0; b < opts.batches; b++) {
      const at = origin + b * opts.interval * 1000;
      await sleep(Math.max(0, at - Date.now()));
      log(`round ${b + 1}: starting ${opts['batch-size']} runs`);
      batchPromises.push(fireBatch(agent, b, origin).then((r) => {
        log(`round ${b + 1}: submitted in ${r.submitted_ms} ms, ${r.failed} failed`);
        batches[b] = r;
      }));
    }
    await Promise.all(batchPromises);
  }
  const finished = await waitStopped(totalRuns);
  const cpuEnd = cpuSnapshot(ids);
  const samples = await stopSamplers();
  log(`all stopped: ${finished}`);

  const dbAfter = (await pg.query(`select xact_commit, xact_rollback, tup_inserted, tup_updated, tup_deleted from pg_stat_database where datname = current_database()`)).rows[0];
  const walAfter = (await pg.query(`select wal_bytes, wal_records from pg_stat_wal`)).rows[0];
  const statements = (await pg.query(`
    select regexp_replace(query, '\\s+', ' ', 'g') as query, calls::bigint as calls,
           total_exec_time as total_ms, mean_exec_time as mean_ms, rows::bigint as rows
    from pg_stat_statements
    where dbid = (select oid from pg_database where datname = current_database())
      and query not ilike '%pg_stat_activity%' and query not ilike '%pg_stat_statements%'
    order by total_exec_time desc`)).rows;

  // ------------------------------------------------------------ read runs
  log('reading executions');
  const runs = [];
  const PAGE = 2000;
  for (let from = firstId; ; from += PAGE) {
    const { rows } = await pg.query(`
      select e.id, e.status, e.finished,
             extract(epoch from e."createdAt") * 1000 as created,
             extract(epoch from e."startedAt") * 1000 as started,
             extract(epoch from e."stoppedAt") * 1000 as stopped,
             d.data
      from execution_entity e left join execution_data d on d."executionId" = e.id
      where e.id > $1 and e.id <= $2 order by e.id`, [from, from + PAGE]);
    const maxId = (await pg.query(`select coalesce(max(id),0)::int as m from execution_entity`)).rows[0].m;
    for (const row of rows) runs.push(digest(row));
    if (from + PAGE >= maxId) break;
  }
  await pg.end();

  const result = analyse({ batches, runs, samples, cpuStart, cpuEnd, statements, dbBefore, dbAfter, walBefore, walAfter, origin });
  result.label = opts.label;
  result.options = opts;
  result.env = {
    workers: Number(process.env.WORKERS || 0) || null,
    worker_concurrency: Number(process.env.WORKER_CONCURRENCY || 0) || null,
    save_on_progress: process.env.SAVE_ON_PROGRESS || null,
    n8n_version: process.env.N8N_VERSION_REPORTED || null,
  };
  fs.writeFileSync(opts.out, JSON.stringify(result, null, 1));
  log(`wrote ${opts.out}`);
  console.log(JSON.stringify(result.summary, null, 1));
})().catch((e) => {
  console.error(e);
  process.exit(1);
});

// The engine container's CPU split by process (engine/start.sh samples each
// process's /proc/<pid>/stat every second): cores used by the main process,
// by all workers, by all task runners, and by the busiest single process.
function engineProcessCpu(fromMs, toMs) {
  let text;
  try { text = fs.readFileSync('/procstat/cpu.log', 'utf8'); } catch { return null; }
  const snaps = new Map(); // ts -> Map(pid -> {name, ppid, ticks})
  for (const line of text.split('\n')) {
    const m = line.match(/^(\d+) (\S+) (\d+) \(.*\) (.*)$/);
    if (!m) continue;
    const ts = Number(m[1]), pid = m[3], rest = m[4].split(' ');
    const ticks = Number(rest[11]) + Number(rest[12]);
    if (!snaps.has(ts)) snaps.set(ts, new Map());
    snaps.get(ts).set(pid, { name: m[2], ppid: rest[1], ticks });
  }
  const times = [...snaps.keys()].sort((a, b) => a - b);
  const t0 = times.find((t) => t >= Math.floor(fromMs / 1000));
  const t1 = [...times].reverse().find((t) => t <= Math.ceil(toMs / 1000));
  if (t0 == null || t1 == null || t1 <= t0) return null;
  const a = snaps.get(t0), b = snaps.get(t1);
  const span = t1 - t0;
  const mainPid = [...b.entries()].find(([, v]) => v.name.startsWith('n8n_start'))?.[0];
  const out = { main: 0, workers: 0, main_runner: 0, worker_runners: 0, busiest: 0, busiest_name: null, per_worker: [] };
  for (const [pid, v] of b) {
    const before = a.get(pid)?.ticks ?? 0;
    const cores = (v.ticks - before) / 100 / span;
    let role;
    if (v.name.startsWith('n8n_start')) role = 'main';
    else if (v.name.startsWith('n8n_worker')) { role = 'workers'; out.per_worker.push(r2(cores)); }
    else if (v.name.includes('task-runner')) role = v.ppid === mainPid ? 'main_runner' : 'worker_runners';
    else continue;
    out[role] += cores;
    if (cores > out.busiest) { out.busiest = cores; out.busiest_name = role; }
  }
  for (const k of ['main', 'workers', 'main_runner', 'worker_runners', 'busiest']) out[k] = r2(out[k]);
  out.seconds = span;
  return out;
}

// engineProcessCpu's results for several windows as one: each number the
// mean weighted by its window's seconds, the busiest process the one with the
// most cores in that mean.
function combineProcessCpu(parts) {
  parts = parts.filter(Boolean);
  if (!parts.length) return null;
  const total = parts.reduce((a, p) => a + p.seconds, 0);
  const w = (f) => r2(parts.reduce((a, p) => a + f(p) * p.seconds, 0) / total);
  const out = { main: w((p) => p.main), workers: w((p) => p.workers), main_runner: w((p) => p.main_runner), worker_runners: w((p) => p.worker_runners) };
  const n = Math.max(...parts.map((p) => p.per_worker.length));
  out.per_worker = Array.from({ length: n }, (_, i) => w((p) => p.per_worker[i] ?? 0));
  const roles = [['main', out.main], ['main_runner', out.main_runner], ['worker_runners', out.worker_runners], ...out.per_worker.map((c) => ['workers', c])];
  const [busiest_name, busiest] = roles.reduce((m, e) => (e[1] > m[1] ? e : m), [null, 0]);
  return { ...out, busiest, busiest_name, seconds: total };
}

// One execution: its timestamps, each step's node time and sleep, and checks.
function digest(row) {
  const out = { id: row.id, status: row.status, created: Number(row.created), started: Number(row.started), stopped: Number(row.stopped) };
  if (!row.data) return { ...out, problem: 'no execution data' };
  let data;
  try { data = parseFlatted(row.data); } catch (e) { return { ...out, problem: 'unparsable data' }; }
  const rd = data.resultData?.runData || {};
  out.error = data.resultData?.error?.message || null;
  out.run = rd.Webhook?.[0]?.data?.main?.[0]?.[0]?.json?.body?.run ?? null;
  out.steps = {};
  out.runsPerNode = {};
  for (const name of STEPS) {
    const r = rd[name];
    out.runsPerNode[name] = r ? r.length : 0;
    if (!r || !r[0]) continue;
    out.steps[name] = { start: r[0].startTime, node_ms: r[0].executionTime, status: r[0].executionStatus };
  }
  if (PARALLEL) {
    const j = rd[JOIN];
    out.runsPerNode[JOIN] = j ? j.length : 0;
    if (j?.[0]) out.join = { start: j[0].startTime, node_ms: j[0].executionTime, status: j[0].executionStatus };
  }
  const last = rd[LAST]?.[0]?.data?.main?.[0]?.[0]?.json;
  out.trail = last?.trail || null;
  out.sleeps = last?.t || null;
  out.finalRun = last?.run ?? null;
  out.state = last?.state ?? null;
  return out;
}

function analyse({ batches, runs, samples, cpuStart, cpuEnd, statements, dbBefore, dbAfter, walBefore, walAfter, origin }) {
  const runIndex = new Map();
  const problems = { missing: 0, duplicated: 0, failed: 0, wrong_order_or_count: 0, unknown_run: 0, wrong_state: 0, states_checked: 0, examples: [] };
  // With STATE=true, each run's final state must be the last map and list
  // written: step3's and step4's in the chain, c's and d's in the parallel run.
  const checkState = process.env.STATE === 'true';
  const wantState = JSON.stringify({ map: { a: 10, b: 20, c: 30 }, list: [10, 20, 30] });
  // With LLMSTUB=true the last step (d, or step4) also saves b's and c's
  // (step2's and step3's) replies: two strings, neither empty.
  const withReplies = process.env.LLMSTUB === 'true';
  const repliesOk = (s) => !withReplies || (Object.keys(s.replies ?? {}).length === 2
    && typeof s.replies.b === 'string' && s.replies.b !== '' && typeof s.replies.c === 'string' && s.replies.c !== '');
  for (const r of runs) {
    if (!r.run || !/^b\d+-\d+$/.test(r.run)) { problems.unknown_run++; continue; }
    if (runIndex.has(r.run)) { problems.duplicated++; problems.examples.push(`duplicate ${r.run}`); continue; }
    runIndex.set(r.run, r);
  }
  for (let b = 0; b < opts.batches; b++)
    for (let i = 0; i < opts['batch-size']; i++)
      if (!runIndex.has(`b${b}-${i}`)) { problems.missing++; if (problems.examples.length < 10) problems.examples.push(`missing b${b}-${i}`); }

  const end = (st) => st.start + st.node_ms;
  // Chain: step k starts after step k-1 ends. Parallel: b and c start after
  // a ends, the join after both, d after the join.
  const orderOk = (r) => PARALLEL
    ? r.runsPerNode[JOIN] === 1 && r.join?.status === 'success'
      && r.steps.b.start >= end(r.steps.a) && r.steps.c.start >= end(r.steps.a)
      && r.join.start >= Math.max(end(r.steps.b), end(r.steps.c)) && r.steps.d.start >= end(r.join)
    : STEPS.every((s, k) => k === 0 || r.steps[s].start >= end(r.steps[STEPS[k - 1]]));
  // The trail d writes is a's, then its join's inputs' in input order (b, c).
  const ok = [];
  for (const r of runIndex.values()) {
    const stepsOk = STEPS.every((s) => r.runsPerNode[s] === 1 && r.steps[s]?.status === 'success');
    const trailOk = JSON.stringify(r.trail) === JSON.stringify(STEPS) && r.finalRun === r.run;
    const timesOk = stepsOk && orderOk(r);
    if (r.status !== 'success' || r.error || r.problem) { problems.failed++; if (problems.examples.length < 10) problems.examples.push(`${r.run}: ${r.status} ${r.error || r.problem || ''}`); continue; }
    if (!stepsOk || !trailOk || !timesOk) { problems.wrong_order_or_count++; if (problems.examples.length < 10) problems.examples.push(`${r.run}: trail ${JSON.stringify(r.trail)}`); continue; }
    if (checkState) {
      problems.states_checked++;
      const got = r.state && JSON.stringify({ map: r.state.map, list: r.state.list });
      if (got !== wantState || Object.keys(r.state).length !== (withReplies ? 3 : 2) || !repliesOk(r.state)) {
        problems.wrong_state++;
        if (problems.examples.length < 10) problems.examples.push(`${r.run}: final state ${JSON.stringify(r.state)}`);
        continue;
      }
    }
    ok.push(r);
  }

  // When the run's own burst started: its batch's start, with one burst.
  const batchOf = (r) => Number(r.run.slice(1, r.run.indexOf('-')));
  const batchStart = (r) => batches[batchOf(r)].burst_starts[Math.floor(Number(r.run.slice(r.run.indexOf('-') + 1)) / burstSize)];
  const latency = [];
  const hop = PARALLEL
    ? { intake: [], queued: [], load: [], to_step1: [], a_b: [], b_c: [], a_c: [], join_wait: [], join: [], join_d: [], finish: [] }
    : { intake: [], queued: [], load: [], to_step1: [], step1_step2: [], step2_step3: [], step3_step4: [], finish: [] };
  // How much b and c ran at the same time: the overlap of their node times.
  const overlap = [];
  const perStep = Object.fromEntries(STEPS.map((s) => [s, { node_ms: [], sleep_ms: [], node_overhead_ms: [] }]));
  const slotHeld = [];
  let lastStop = 0;
  for (const r of ok) {
    const B = batchStart(r);
    latency.push(r.stopped - B);
    lastStop = Math.max(lastStop, r.stopped);
    const s1 = r.steps[STEPS[0]];
    hop.intake.push(r.created - B);
    hop.queued.push(r.started - r.created);
    hop.load.push(s1.start - r.started);
    hop.to_step1.push(s1.start - B);
    if (PARALLEL) {
      const { a, b, c, d } = r.steps;
      // a's end to b's start; b's end to c's start (negative if they
      // overlapped); a's end to c's start, b included.
      hop.a_b.push(b.start - end(a));
      hop.b_c.push(c.start - end(b));
      hop.a_c.push(c.start - end(a));
      // The later branch's end to the join's start, the join itself, then d.
      hop.join_wait.push(r.join.start - Math.max(end(b), end(c)));
      hop.join.push(r.join.node_ms);
      hop.join_d.push(d.start - end(r.join));
      overlap.push(Math.max(0, Math.min(end(b), end(c)) - Math.max(b.start, c.start)));
    } else {
      for (let k = 1; k < STEPS.length; k++) {
        const prev = r.steps[STEPS[k - 1]], cur = r.steps[STEPS[k]];
        hop[`${STEPS[k - 1]}_${STEPS[k]}`].push(cur.start - end(prev));
      }
    }
    hop.finish.push(r.stopped - end(r.steps[LAST]));
    for (const s of STEPS) {
      const st = r.steps[s];
      const [t0, t1] = r.sleeps[s];
      perStep[s].node_ms.push(st.node_ms);
      perStep[s].sleep_ms.push(t1 - t0);
      perStep[s].node_overhead_ms.push(st.node_ms - (t1 - t0));
    }
    slotHeld.push(r.stopped - r.started);
  }

  const firstStart = batches[0].start;
  // The wall time, first request to last stop, pauses between batches included.
  const elapsed = (lastStop - firstStart) / 1000;
  // Each batch on its own: its first request to its last run's stop.
  const batchSeconds = [];
  // When the engine was busy: each batch's start to its last run's stop.
  const busyWindows = [];
  const perBatch = batches.map((bt) => {
    const mine = ok.filter((r) => batchOf(r) === bt.batch);
    const stop = Math.max(0, ...mine.map((r) => r.stopped));
    const s = (stop - bt.start) / 1000;
    batchSeconds.push(s);
    busyWindows.push([bt.start, stop]);
    return {
      batch: bt.batch, runs_ok: mine.length, seconds: r1(s), runs_per_s: r1(mine.length / s),
      latency_ms: stats(mine.map((r) => r.stopped - batchStart(r))),
    };
  });
  // With --after-done the pauses between batches don't count: the time is
  // the sum of the batches' own. Otherwise batches overlap, and it's the wall time.
  const seconds = afterDone ? batchSeconds.reduce((a, b) => a + b, 0) : elapsed;
  const runsPerS = ok.length / seconds;

  // Bull's active jobs: slots held, while there was work waiting.
  const busy = samples.queue.filter((q) => q.t >= firstStart && q.t <= lastStop);
  const activeMean = busy.reduce((a, q) => a + q.active, 0) / Math.max(1, busy.length);
  const backlogged = busy.filter((q) => q.wait > 0);
  const activeWhileBacklogged = backlogged.reduce((a, q) => a + q.active, 0) / Math.max(1, backlogged.length);
  const slots = Number(process.env.SLOTS) || 50;
  // Little's law: idle slot-time per execution = idle slots x time / executions.
  const idleSlotMsPerRun = backlogged.length
    ? ((slots - activeWhileBacklogged) * (backlogged.length * 0.1) * 1000) / ok.length
    : null;

  // Busy Postgres backends by wait event, mean over the scenario.
  const act = samples.activity.filter((a) => a.t >= firstStart && a.t <= lastStop);
  const waitTotals = {};
  for (const a of act) for (const [k, v] of Object.entries(a)) if (k !== 't') waitTotals[k] = (waitTotals[k] || 0) + v;
  const waits = Object.fromEntries(Object.entries(waitTotals).map(([k, v]) => [k, r2(v / Math.max(1, act.length))]).sort((a, b) => b[1] - a[1]));
  const busyBackends = r2(Object.values(waitTotals).reduce((a, b) => a + b, 0) / Math.max(1, act.length));

  // CPU per container, cores used (from cgroup counters). With
  // --after-done, `cores` counts only the busy windows (each batch's start to
  // its last run's stop), reading the 1 s samples' counters interpolated at
  // the windows' edges; `cores_elapsed` is over the whole scenario, pauses
  // included. Otherwise both are over the whole scenario.
  const cpu = {};
  const span = (cpuEnd.t - cpuStart.t) / 1000;
  const snaps = [cpuStart, ...samples.cpu, cpuEnd].sort((a, b) => a.t - b.t);
  const usageAt = (name, t) => {
    let i = snaps.findIndex((x) => x.t >= t);
    if (i <= 0) i = i < 0 ? snaps.length - 1 : 1;
    const a = snaps[i - 1], b = snaps[i];
    if (!a[name] || !b[name]) return null;
    const f = b.t === a.t ? 0 : Math.min(1, Math.max(0, (t - a.t) / (b.t - a.t)));
    return a[name].usage_usec + f * (b[name].usage_usec - a[name].usage_usec);
  };
  const busySpan = busyWindows.reduce((a, [t0, t1]) => a + (t1 - t0), 0) / 1000;
  const busyCores = (name) => {
    let used = 0;
    for (const [t0, t1] of busyWindows) {
      const u0 = usageAt(name, t0), u1 = usageAt(name, t1);
      if (u0 === null || u1 === null) return null;
      used += (u1 - u0) / 1e6;
    }
    return used / busySpan;
  };
  for (const name of Object.keys(cpuEnd)) {
    if (name === 't' || !cpuEnd[name] || !cpuStart[name]) continue;
    const used = (cpuEnd[name].usage_usec - cpuStart[name].usage_usec) / 1e6;
    const busy = afterDone ? busyCores(name) : null;
    cpu[name] = {
      cores: r2(busy ?? used / span),
      cores_elapsed: r2(used / span),
      throttled_periods: cpuEnd[name].nr_throttled - cpuStart[name].nr_throttled,
      throttled_s: r2((cpuEnd[name].throttled_usec - cpuStart[name].throttled_usec) / 1e6),
    };
  }
  // Peak 1-second CPU per container.
  const cpuPeak = {};
  for (let i = 1; i < samples.cpu.length; i++) {
    const a = samples.cpu[i - 1], b = samples.cpu[i];
    const dt = (b.t - a.t) / 1000;
    for (const name of Object.keys(b)) {
      if (name === 't' || !a[name] || !b[name]) continue;
      cpuPeak[name] = Math.max(cpuPeak[name] || 0, (b[name].usage_usec - a[name].usage_usec) / 1e6 / dt);
    }
  }
  for (const k of Object.keys(cpuPeak)) if (cpu[k]) cpu[k].peak_1s = r2(cpuPeak[k]);

  for (const [name, id] of Object.entries(cgroupIds())) {
    if (!cpu[name]) continue;
    try { cpu[name].memory_peak_mb = Math.round(Number(fs.readFileSync(`/hostcg/docker/${id}/memory.peak`, 'utf8')) / 1048576); } catch {}
    try { cpu[name].oom_kills = Number(fs.readFileSync(`/hostcg/docker/${id}/memory.events`, 'utf8').match(/oom_kill (\d+)/)[1]); } catch {}
  }
  // The split by process: with --after-done, each busy window's, averaged
  // weighted by its length, as `cores` above.
  cpu.engine_processes = afterDone
    ? combineProcessCpu(busyWindows.map(([t0, t1]) => engineProcessCpu(t0, t1)))
    : engineProcessCpu(cpuStart.t, cpuEnd.t);

  const totalCalls = statements.reduce((a, s) => a + Number(s.calls), 0);
  const totalStmtMs = statements.reduce((a, s) => a + s.total_ms, 0);
  const pgSpan = (cpuEnd.t - cpuStart.t) / 1000;
  const top = statements.slice(0, 12).map((s) => ({
    query: s.query.slice(0, 160),
    calls: Number(s.calls),
    per_s: r1(Number(s.calls) / pgSpan),
    per_run: r2(Number(s.calls) / ok.length),
    mean_ms: r2(s.mean_ms),
    total_s: r2(s.total_ms / 1000),
    share_pct: r1((100 * s.total_ms) / totalStmtMs),
  }));

  const commits = Number(dbAfter.xact_commit) - Number(dbBefore.xact_commit);
  const walBytes = Number(walAfter.wal_bytes) - Number(walBefore.wal_bytes);
  const queueMaxWait = Math.max(0, ...samples.queue.map((q) => q.wait));

  const summary = {
    label: opts.label,
    runs_ok: ok.length,
    runs_expected: opts.batches * opts['batch-size'],
    problems,
    seconds: r1(seconds),
    elapsed_s: r1(elapsed),
    runs_per_s: r1(runsPerS),
    steps_per_s: r1(runsPerS * STEPS.length),
    latency_ms: stats(latency),
    load: { batches: opts.batches, batch_size: opts['batch-size'], bursts: opts.bursts, burst_interval_s: opts['burst-interval'], interval_s: opts.interval, after_done: afterDone },
    // Each batch's own. With --after-done, seconds and runs_per_s above are
    // these summed, without the pauses between batches; elapsed_s has them.
    batches: perBatch,
    submit: batches.map((b) => ({ batch: b.batch, submitted_ms: b.submitted_ms, failed: b.failed, errors: b.errors, response_ms: b.response_ms })),
    hops_p50_ms: Object.fromEntries(Object.entries(hop).map(([k, v]) => [k, stats(v)?.p50])),
    hops_mean_ms: Object.fromEntries(Object.entries(hop).map(([k, v]) => [k, stats(v)?.mean])),
    ...(PARALLEL ? {
      shape: 'parallel',
      // b and c run one after the other, or (if ever) at the same time.
      bc_overlap: {
        mean_ms: r2(overlap.reduce((x, y) => x + y, 0) / Math.max(1, overlap.length)),
        max_ms: r2(Math.max(0, ...overlap)),
        runs_overlapped: overlap.filter((v) => v > 0).length,
        share_overlapped: r2(overlap.filter((v) => v > 0).length / Math.max(1, overlap.length)),
        // a's start to d's end, inside the worker: 40 ms of sleeps in a row,
        // 30 ms if b and c ran at once.
        a_start_to_d_end_ms: stats(ok.map((r) => end(r.steps.d) - r.steps.a.start)),
      },
    } : { shape: 'chain' }),
    per_step_mean_ms: Object.fromEntries(STEPS.map((s) => [s, {
      node: stats(perStep[s].node_ms).mean, sleep: stats(perStep[s].sleep_ms).mean, node_overhead: stats(perStep[s].node_overhead_ms).mean,
    }])),
    slot: {
      slots,
      held_per_run_ms: stats(slotHeld),
      active_mean: r2(activeMean),
      active_while_backlogged: r2(activeWhileBacklogged),
      idle_slot_ms_per_run: r2(idleSlotMsPerRun),
      queue_wait_max: queueMaxWait,
    },
    postgres: {
      queries_per_s: r1(totalCalls / pgSpan),
      queries_per_run: r1(totalCalls / ok.length),
      commits_per_s: r1(commits / pgSpan),
      commits_per_run: r1(commits / ok.length),
      wal_kb_per_run: r1(walBytes / 1024 / ok.length),
      tup_inserted: Number(dbAfter.tup_inserted) - Number(dbBefore.tup_inserted),
      tup_updated: Number(dbAfter.tup_updated) - Number(dbBefore.tup_updated),
      busy_backends_mean: busyBackends,
      waits_mean: waits,
      top,
    },
    cpu,
    memory: memoryOf(samples.mem),
  };

  // Time series, 1 s buckets, for the README's charts and for checking.
  const series = [];
  const t0 = firstStart;
  const tEnd = lastStop;
  for (let t = t0; t <= tEnd + 1000; t += 1000) {
    const q = samples.queue.filter((x) => x.t >= t && x.t < t + 1000);
    const done = ok.filter((r) => r.stopped >= t && r.stopped < t + 1000).length;
    series.push({ s: (t - t0) / 1000, done, active: r1(q.reduce((a, x) => a + x.active, 0) / Math.max(1, q.length)), wait: q.length ? q[q.length - 1].wait : null });
  }
  return { summary, series };
}
