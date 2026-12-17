// Prints results/*.json files (from scenario.js) as Markdown tables, one
// column per file.
//   node scripts/report.js results/a.json results/b.json
const fs = require('fs');

const files = process.argv.slice(2);
const res = files.map((f) => ({ f, ...JSON.parse(fs.readFileSync(f, 'utf8')) }));
const S = res.map((r) => r.summary);
const fmt = (x) => (x == null ? '–' : typeof x === 'number' ? x.toLocaleString('en-US', { maximumFractionDigits: 2 }) : String(x));
const ms = (x) => (x == null ? '–' : x >= 1000 ? `${(x / 1000).toLocaleString('en-US', { maximumFractionDigits: 1 })} s` : `${fmt(x)} ms`);

function table(title, rows) {
  console.log(`\n### ${title}\n`);
  console.log(`| | ${S.map((_, i) => `Run ${i + 1}`).join(' | ')} |`);
  console.log(`|---|${S.map(() => '---').join('|')}|`);
  for (const [name, get] of rows) console.log(`| ${name} | ${S.map((s) => { try { return get(s); } catch { return '–'; } }).join(' | ')} |`);
}

console.log(res.map((r, i) => `- Run ${i + 1}: ${r.label} (${r.f})`).join('\n'));

table('Outcome', [
  ['Runs finished', (s) => `${fmt(s.runs_ok)} of ${fmt(s.runs_expected)}`],
  ['Missing / duplicated / failed / out of order', (s) => `${s.problems.missing} / ${s.problems.duplicated} / ${s.problems.failed} / ${s.problems.wrong_order_or_count}`],
  ['Final states checked (wrong)', (s) => `${fmt(s.problems.states_checked)} (${fmt(s.problems.wrong_state)})`],
  ['All done in', (s) => `${fmt(s.seconds)} s`],
  ['Runs/s (steps/s)', (s) => `${fmt(s.runs_per_s)} (${fmt(s.steps_per_s)})`],
  ['Latency p50 / p90 / p99 / max', (s) => `${ms(s.latency_ms.p50)} / ${ms(s.latency_ms.p90)} / ${ms(s.latency_ms.p99)} / ${ms(s.latency_ms.max)}`],
  ...[0, 1, 2].map((b) => [`Round ${b + 1} submitted in (failed)`, (s) => `${ms(s.submit[b].submitted_ms)} (${s.submit[b].failed})`]),
]);

// The chain's files and the parallel workflow's (scenario.js with
// SHAPE=parallel) have different hops; the first file's shape decides.
const parallel = S[0].shape === 'parallel';
const hop = (k) => (s) => `${ms(s.hops_p50_ms[k])} (${ms(s.hops_mean_ms[k])})`;

if (parallel) table('Where a run\'s time went, p50 (mean)', [
  ['Round start → execution row created (webhook intake)', hop('intake')],
  ['Created → a worker starts it (Bull queue)', hop('queued')],
  ['Worker start → a starts', hop('load')],
  ['= Waiting for a', hop('to_step1')],
  ['a end → b start', hop('a_b')],
  ['b end → c start (negative: they overlapped)', hop('b_c')],
  ['a end → c start', hop('a_c')],
  ['Later of b, c end → join starts', hop('join_wait')],
  ['join (Merge node) runs', hop('join')],
  ['join end → d start', hop('join_d')],
  ['d end → run recorded finished', hop('finish')],
]);

if (parallel) table('b and c: did they run at the same time?', [
  ['Overlap of b and c, mean / max', (s) => `${ms(s.bc_overlap.mean_ms)} / ${ms(s.bc_overlap.max_ms)}`],
  ['Runs where they overlapped', (s) => `${fmt(s.bc_overlap.runs_overlapped)} of ${fmt(s.runs_ok)} (${fmt(100 * s.bc_overlap.share_overlapped)}%)`],
  ['a start → d end, p50 (mean); 30 ms of sleeps if b and c overlap, 40 if not', (s) => `${ms(s.bc_overlap.a_start_to_d_end_ms.p50)} (${ms(s.bc_overlap.a_start_to_d_end_ms.mean)})`],
]);

if (!parallel) table('Where a run\'s time went, p50 (mean)', [
  ['Round start → execution row created (webhook intake)', (s) => `${ms(s.hops_p50_ms.intake)} (${ms(s.hops_mean_ms.intake)})`],
  ['Created → a worker starts it (Bull queue)', (s) => `${ms(s.hops_p50_ms.queued)} (${ms(s.hops_mean_ms.queued)})`],
  ['Worker start → step1 starts', (s) => `${ms(s.hops_p50_ms.load)} (${ms(s.hops_mean_ms.load)})`],
  ['= Waiting for step1', (s) => `${ms(s.hops_p50_ms.to_step1)} (${ms(s.hops_mean_ms.to_step1)})`],
  ['step1 → step2', (s) => `${ms(s.hops_p50_ms.step1_step2)} (${ms(s.hops_mean_ms.step1_step2)})`],
  ['step2 → step3', (s) => `${ms(s.hops_p50_ms.step2_step3)} (${ms(s.hops_mean_ms.step2_step3)})`],
  ['step3 → step4', (s) => `${ms(s.hops_p50_ms.step3_step4)} (${ms(s.hops_mean_ms.step3_step4)})`],
  ['step4 end → run recorded finished', (s) => `${ms(s.hops_p50_ms.finish)} (${ms(s.hops_mean_ms.finish)})`],
]);

table('Per step, mean ms: node time (of which sleep)', Object.keys(S[0].per_step_mean_ms).map((st) =>
  [st, (s) => `${fmt(s.per_step_mean_ms[st].node)} (${fmt(s.per_step_mean_ms[st].sleep)})`]));

table('Worker slots', [
  ['Slots', (s) => s.slot.slots],
  ['Slot held per run, mean / p50 / p99', (s) => `${ms(s.slot.held_per_run_ms.mean)} / ${ms(s.slot.held_per_run_ms.p50)} / ${ms(s.slot.held_per_run_ms.p99)}`],
  ['Slot held per step (mean / 4)', (s) => ms(s.slot.held_per_run_ms.mean / 4)],
  ['Slots held while runs were queued, mean', (s) => fmt(s.slot.active_while_backlogged)],
  ['Freed slot idle per run (Little\'s law)', (s) => ms(s.slot.idle_slot_ms_per_run)],
  ['Max runs waiting in Bull', (s) => fmt(s.slot.queue_wait_max)],
]);

table('Postgres', [
  ['Queries/s (per run)', (s) => `${fmt(s.postgres.queries_per_s)} (${fmt(s.postgres.queries_per_run)})`],
  ['Commits/s (per run)', (s) => `${fmt(s.postgres.commits_per_s)} (${fmt(s.postgres.commits_per_run)})`],
  ['WAL per run', (s) => `${fmt(s.postgres.wal_kb_per_run)} KB`],
  ['Busy backends, mean', (s) => fmt(s.postgres.busy_backends_mean)],
  ['Busy by wait event, mean', (s) => Object.entries(s.postgres.waits_mean).slice(0, 6).map(([k, v]) => `${k} ${v}`).join(', ')],
]);

table('CPU, cores used over the scenario (peak 1 s; throttled s)', [
  ...Object.keys(S[0].cpu).filter((c) => c !== 'engine_processes').map((c) =>
    [c, (s) => `${fmt(s.cpu[c].cores)} (${fmt(s.cpu[c].peak_1s)}; ${fmt(s.cpu[c].throttled_s)})`]),
  ...Object.keys(S[0].cpu).filter((c) => c !== 'engine_processes').map((c) =>
    [`${c} memory peak (OOM kills)`, (s) => `${fmt(s.cpu[c].memory_peak_mb)} MB (${fmt(s.cpu[c].oom_kills)})`]),
  ['engine: main process', (s) => fmt(s.cpu.engine_processes.main)],
  ['engine: workers (each)', (s) => `${fmt(s.cpu.engine_processes.workers)} (${s.cpu.engine_processes.per_worker.join(', ')})`],
  ['engine: workers\' task runners', (s) => fmt(s.cpu.engine_processes.worker_runners)],
]);

res.forEach((r, i) => {
  console.log(`\n### Run ${i + 1}: top statements by total time\n`);
  console.log('| Statement | Calls/s | Per run | Mean ms | Total s | Share |');
  console.log('|---|---|---|---|---|---|');
  for (const t of r.summary.postgres.top.slice(0, 8))
    console.log(`| \`${t.query.replace(/\|/g, '\\|').slice(0, 110)}\` | ${fmt(t.per_s)} | ${fmt(t.per_run)} | ${fmt(t.mean_ms)} | ${fmt(t.total_s)} | ${fmt(t.share_pct)}% |`);
});
