package main

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"reflect"
	"sort"
	"strings"

	"temporalbench/chain"
)

type analysisInput struct {
	opts                        scenarioOpts
	batches                     []batchResult
	runs                        []*runRec
	dump                        *workerDump
	samples                     samples
	cpuStart, cpuEnd            cpuSnap
	ids                         map[string]string
	dbBefore, dbAfter           dbCount
	walBefore, walAfter         dbCount
	statements                  []statement
	metricsBefore, metricsAfter map[string]float64
}

type problems struct {
	Missing           int `json:"missing"`
	Duplicated        int `json:"duplicated"`
	Failed            int `json:"failed"`
	WrongOrderCount   int `json:"wrong_order_or_count"`
	RetriedSteps      int `json:"retried_steps"`
	RedispatchedSteps int `json:"redispatched_steps"`
	StepExecutions    int `json:"step_executions"`
	ExtraExecutions   int `json:"extra_step_executions"`
	WTNotCompleted    int `json:"workflow_tasks_failed_or_timed_out"`
	// Runs of StateWorkflow whose final state isn't chain.FinalState, and how
	// many runs' final states were checked.
	WrongState       int      `json:"wrong_state"`
	StatesChecked    int      `json:"states_checked"`
	WTNotCompletedBy []string `json:"workflow_task_outcomes,omitempty"`
	Examples         []string `json:"examples"`
}

type summary struct {
	Label        string         `json:"label"`
	Options      scenarioOpts   `json:"options"`
	Env          map[string]any `json:"env"`
	RunsOK       int            `json:"runs_ok"`
	RunsExpected int            `json:"runs_expected"`
	Problems     problems       `json:"problems"`
	Seconds      float64        `json:"seconds"`
	ElapsedS     float64        `json:"elapsed_s"`
	RunsPerS     float64        `json:"runs_per_s"`
	StepsPerS    float64        `json:"steps_per_s"`
	LatencyMs    *dist          `json:"latency_ms"`
	// Each batch's own runs/s and latency. With --after-done, Seconds and
	// RunsPerS are these summed, without the pauses; ElapsedS has them.
	Batches       []batchSummary   `json:"batches"`
	Submit        []batchResult    `json:"submit"`
	Hops          map[string]*dist `json:"hops_ms"`
	PerStep       map[string]any   `json:"per_step"`
	Slots         map[string]any   `json:"slots"`
	WorkflowTasks map[string]any   `json:"workflow_tasks"`
	Backlog       map[string]any   `json:"backlog"`
	Postgres      map[string]any   `json:"postgres"`
	CPU           map[string]any   `json:"cpu"`
	Temporal      map[string]any   `json:"temporal_metrics"`
	// Each container's memory (cgroup memory.current and memory.stat), in MB:
	// mean and peak over the scenario's samples.
	Memory map[string]any `json:"memory"`
	// With the Parallel workflow: how b and c overlapped in each run.
	Parallel map[string]any `json:"parallel,omitempty"`
}

type batchSummary struct {
	Batch     int     `json:"batch"`
	RunsOK    int     `json:"runs_ok"`
	Seconds   float64 `json:"seconds"`
	RunsPerS  float64 `json:"runs_per_s"`
	LatencyMs *dist   `json:"latency_ms"`
}

type seriesPoint struct {
	S            int                `json:"s"`
	RunsStarted  int                `json:"runs_started"`
	RunsDone     int                `json:"runs_done"`
	StepsStarted int                `json:"steps_started"`
	ActWaiting   int                `json:"steps_waiting"`
	WTWaiting    int                `json:"wts_waiting"`
	OpenRuns     int                `json:"open_runs"`
	SlotsInUse   float64            `json:"slots_in_use"`
	PgBusy       float64            `json:"pg_busy"`
	Cores        map[string]float64 `json:"cores"`
}

type result struct {
	Summary summary       `json:"summary"`
	Series  []seriesPoint `json:"series"`
}

// counter counts sorted event times at or before t.
type counter []int64

func (c counter) at(t int64) int { return sort.Search(len(c), func(i int) bool { return c[i] > t }) }

func sortedTimes(v []int64) counter {
	sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
	return counter(v)
}

func analyse(in analysisInput) result {
	o := in.opts
	parallel := o.Workflow == chain.ParallelWorkflowType
	steps := chain.Steps
	if parallel {
		steps = chain.ParallelSteps
	}
	nSteps := len(steps)
	pr := problems{}
	ex := func(s string) {
		if len(pr.Examples) < 12 {
			pr.Examples = append(pr.Examples, s)
		}
	}

	// ---------------------------------------------------------- checks
	// Each step's executions as the worker saw them: exactly one each.
	execs := map[string]int{}
	for _, e := range in.dump.Executions {
		execs[e.Run+"/"+e.Step]++
		if e.Attempt > 1 {
			pr.RetriedSteps++
		}
	}
	pr.StepExecutions = len(in.dump.Executions)
	for k, n := range execs {
		if n > 1 {
			pr.ExtraExecutions += n - 1
			ex(fmt.Sprintf("%s executed %d times", k, n))
		}
	}
	wtOutcomes := map[string]int{}
	var ok []*runRec
	var want map[string]any
	if b, err := json.Marshal(chain.FinalState()); err == nil {
		_ = json.Unmarshal(b, &want)
	}
	checkState := o.Workflow == chain.StateWorkflowType || parallel
	for _, r := range in.runs {
		if !r.Found {
			pr.Missing++
			ex(fmt.Sprintf("missing %s (%s)", r.ID, r.Problem))
			continue
		}
		for _, w := range r.WTOrder {
			if w.Outcome != "completed" {
				pr.WTNotCompleted++
				wtOutcomes[w.Outcome]++
			}
		}
		if r.Status != "completed" || r.Problem != "" {
			pr.Failed++
			ex(fmt.Sprintf("%s: %s %s", r.ID, r.Status, r.Problem))
			continue
		}
		var good bool
		if parallel {
			good = checkParallel(r, execs, &pr, ex)
		} else {
			good = len(r.Acts) == nSteps && strings.Join(r.Trail, ",") == strings.Join(chain.Steps, ",")
		}
		for k, a := range r.Acts {
			if !good || parallel {
				break
			}
			good = a.Type == chain.Steps[k] && a.Outcome == "completed" && a.Out.Run == r.ID &&
				strings.Join(a.Out.Trail, ",") == strings.Join(chain.Steps[:k+1], ",") &&
				execs[r.ID+"/"+a.Type] == 1 && a.Started > 0 && a.Completed > 0
			if good && k > 0 {
				good = a.Out.Start >= r.Acts[k-1].Out.End && a.Scheduled >= r.Acts[k-1].Completed
			}
			if good && a.Attempt > 1 {
				// Dispatched before but never run (the worker ran it once):
				// the earlier attempt timed out and Temporal dispatched it
				// again. Correct, but counted.
				pr.RedispatchedSteps++
				ex(fmt.Sprintf("%s %s ran as attempt %d", r.ID, a.Type, a.Attempt))
			}
		}
		if good && (r.WTByDone[r.ClosedBy] == nil) {
			good = false
		}
		if good && checkState {
			pr.StatesChecked++
			if os.Getenv("LLMSTUB") == "true" && !savedReplies(r.State) {
				pr.WrongState++
				ex(fmt.Sprintf("%s: final state %v, want b's and c's replies", r.ID, r.State))
				continue
			}
			if !reflect.DeepEqual(withoutReplies(r.State), want) {
				pr.WrongState++
				ex(fmt.Sprintf("%s: final state %v", r.ID, r.State))
				continue
			}
		}
		if !good {
			pr.WrongOrderCount++
			ex(fmt.Sprintf("%s: %d steps, trail %v", r.ID, len(r.Acts), r.Trail))
			continue
		}
		ok = append(ok, r)
	}
	for k, n := range wtOutcomes {
		pr.WTNotCompletedBy = append(pr.WTNotCompletedBy, fmt.Sprintf("%s ×%d", k, n))
	}
	sort.Strings(pr.WTNotCompletedBy)

	// ---------------------------------------------------------- latency, hops
	// When the run's own burst started: its batch's start, with one burst.
	burstSize := o.BatchSize / max(o.Bursts, 1)
	batchStart := func(r *runRec) int64 {
		bt := in.batches[r.Batch]
		var i int
		fmt.Sscanf(r.ID[strings.IndexByte(r.ID, '-')+1:], "%d", &i)
		if k := i / burstSize; k < len(bt.BurstStarts) {
			return bt.BurstStarts[k]
		}
		return bt.Start
	}
	var latency []float64
	hops := map[string][]float64{}
	add := func(k string, ns int64) { hops[k] = append(hops[k], ms(ns)) }
	perStep := map[string]map[string][]float64{}
	for _, s := range steps {
		perStep[s] = map[string][]float64{}
	}
	var lastClose int64
	var overlaps, startGaps []float64
	var concurrent, together int
	for _, r := range ok {
		B := batchStart(r)
		latency = append(latency, ms(r.Closed-B))
		if r.Closed > lastClose {
			lastClose = r.Closed
		}
		if parallel {
			ov, gap := parallelHops(r, B, add)
			overlaps = append(overlaps, ms(max(ov, 0)))
			startGaps = append(startGaps, ms(gap))
			if ov > 0 {
				concurrent++
			}
			m := actsByType(r)
			if m["b"].ByWT == m["c"].ByWT {
				together++
			}
		} else {
			chainHops(r, B, add)
		}
		for _, a := range r.Acts {
			ps := perStep[a.Type]
			ps["activity"] = append(ps["activity"], ms(a.Out.End-a.Out.Start))
			ps["sleep"] = append(ps["sleep"], ms(a.Out.SleepEnd-a.Out.SleepStart))
			ps["server_started_to_completed"] = append(ps["server_started_to_completed"], ms(a.Completed-a.Started))
			ps["queue"] = append(ps["queue"], ms(a.Started-a.Scheduled))
		}
	}
	var parOut map[string]any
	if parallel {
		n := math.Max(1, float64(len(ok)))
		parOut = map[string]any{
			// How long b's and c's code ran at the same time, per run (0 if
			// they didn't overlap), and the share of runs where they did.
			"bc_overlap_ms":     distOf(overlaps),
			"bc_concurrent_pct": r1(100 * float64(concurrent) / n),
			// The gap between b's and c's code starting.
			"bc_start_gap_ms": distOf(startGaps),
			// Runs whose b and c were scheduled by the same workflow task.
			"bc_scheduled_together_pct": r1(100 * float64(together) / n),
		}
	}
	firstStart := in.batches[0].Start
	// The wall time, first start call to last close, pauses between batches
	// included.
	elapsed := ms(lastClose-firstStart) / 1000
	// Each batch on its own: its first start call to its last run's close.
	perBatch := make([]batchSummary, len(in.batches))
	var batchSeconds float64
	// When the engine was busy, in Unix ms: each batch's start to its last
	// run's close.
	var busyWindows [][2]int64
	for b, bt := range in.batches {
		var lat []float64
		var stop int64
		for _, r := range ok {
			if r.Batch == b {
				lat = append(lat, ms(r.Closed-batchStart(r)))
				stop = max(stop, r.Closed)
			}
		}
		s := ms(stop-bt.Start) / 1000
		batchSeconds += s
		busyWindows = append(busyWindows, [2]int64{bt.Start / 1e6, stop / 1e6})
		perBatch[b] = batchSummary{Batch: b, RunsOK: len(lat), Seconds: r1(s), RunsPerS: r1(float64(len(lat)) / s), LatencyMs: distOf(lat)}
	}
	// With --after-done the pauses between batches don't count: the time is
	// the sum of the batches' own. Otherwise batches overlap, and it's the
	// wall time.
	seconds := elapsed
	if o.AfterDone {
		seconds = batchSeconds
	}
	runsPerS := float64(len(ok)) / seconds
	hopDists := map[string]*dist{}
	for k, v := range hops {
		hopDists[k] = distOf(v)
	}
	perStepOut := map[string]any{}
	var allAct, allSleep []float64
	for _, s := range steps {
		m := map[string]any{}

		for k, v := range perStep[s] {
			m[k] = distOf(v)
		}
		allAct = append(allAct, perStep[s]["activity"]...)
		allSleep = append(allSleep, perStep[s]["sleep"]...)
		perStepOut[s] = m
	}
	perStepOut["all"] = map[string]any{"activity": distOf(allAct), "sleep": distOf(allSleep)}

	// ---------------------------------------------------------- backlog from the histories
	var actSched, actStart, wtSched, wtStart, runStart, runClose []int64
	for _, r := range in.runs {
		if !r.Found {
			continue
		}
		runStart = append(runStart, r.Started)
		if r.Closed > 0 {
			runClose = append(runClose, r.Closed)
		}
		for _, a := range r.Acts {
			actSched = append(actSched, a.Scheduled)
			if a.Started > 0 {
				actStart = append(actStart, a.Started)
			}
		}
		for _, w := range r.WTOrder {
			wtSched = append(wtSched, w.Scheduled)
			if w.Started > 0 {
				wtStart = append(wtStart, w.Started)
			}
		}
	}
	cActSched, cActStart := sortedTimes(actSched), sortedTimes(actStart)
	cWTSched, cWTStart := sortedTimes(wtSched), sortedTimes(wtStart)
	cRunStart, cRunClose := sortedTimes(runStart), sortedTimes(runClose)
	actWaiting := func(tNs int64) int { return cActSched.at(tNs) - cActStart.at(tNs) }

	// ---------------------------------------------------------- slots
	act := in.dump.Activity
	slots := float64(act.Slots)
	var inScenario, backlogged [][3]int64
	for _, s := range act.Samples {
		t := s[0] * 1e6
		if t < firstStart || t > lastClose {
			continue
		}
		inScenario = append(inScenario, s)
		if actWaiting(t) > 0 {
			backlogged = append(backlogged, s)
		}
	}
	meanCol := func(v [][3]int64, col int) float64 {
		if len(v) == 0 {
			return math.NaN()
		}
		sum := 0.0
		for _, s := range v {
			sum += float64(s[col])
		}
		return sum / float64(len(v))
	}
	// Little's law over the backlogged samples: idle slot-time divided by the
	// steps started meanwhile.
	var idleSlotMs float64
	var startsBacklogged int
	for _, s := range backlogged {
		idleSlotMs += (slots - float64(s[1])) * 100
		t := s[0] * 1e6
		startsBacklogged += cActStart.at(t) - cActStart.at(t-100e6)
	}
	held := usToMs(act.HeldUs)
	gaps := usToMs(act.GapUs)
	heldD := distOf(held)
	slotOut := map[string]any{
		"slots":                   act.Slots,
		"tasks":                   act.Used,
		"eager_tasks":             act.EagerUsed,
		"eager_share_pct":         r1(100 * float64(act.EagerUsed) / math.Max(1, float64(act.Used))),
		"eager_tried":             act.EagerTried,
		"eager_reserved":          act.EagerGot,
		"reserved_unused":         act.Unused,
		"held_ms":                 heldD,
		"activity_ms":             distOf(allAct),
		"sleep_ms":                distOf(allSleep),
		"in_use_mean":             r2(meanCol(inScenario, 1)),
		"issued_mean":             r2(meanCol(inScenario, 2)),
		"polls_outstanding_mean":  r2(meanCol(inScenario, 2) - meanCol(inScenario, 1)),
		"in_use_while_backlogged": r2(meanCol(backlogged, 1)),
		"backlogged_s":            r1(float64(len(backlogged)) / 10),
		"freed_slot_wait_ms":      distOf(gaps),
		"idle_slot_ms_per_step":   r2(idleSlotMs / math.Max(1, float64(startsBacklogged))),
	}
	if heldD != nil {
		slotOut["sleep_share_pct"] = r1(100 * mean(allSleep) / heldD.Mean)
	}
	wft := in.dump.Workflow
	wtSamples := filterSamples(wft.Samples, firstStart, lastClose)
	wtOut := map[string]any{
		"polls_outstanding_mean": r2(meanCol(wtSamples, 2) - meanCol(wtSamples, 1)),
		"slots":                  wft.Slots,
		"tasks":                  wft.Used,
		"tasks_per_run":          r2(float64(wft.Used) / math.Max(1, float64(len(ok)))),
		"held_ms":                distOf(usToMs(wft.HeldUs)),
		"in_use_mean":            r2(meanCol(filterSamples(wft.Samples, firstStart, lastClose), 1)),
		"freed_slot_wait_ms":     distOf(usToMs(wft.GapUs)),
	}

	// ---------------------------------------------------------- backlog
	maxAct, maxWT, maxOpen := 0, 0, 0
	var sumAct, sumWT, sumOpen float64
	var nb int
	for t := firstStart; t <= lastClose; t += 100e6 {
		a := actWaiting(t)
		w := cWTSched.at(t) - cWTStart.at(t)
		op := cRunStart.at(t) - cRunClose.at(t)
		maxAct, maxWT, maxOpen = max(maxAct, a), max(maxWT, w), max(maxOpen, op)
		sumAct += float64(a)
		sumWT += float64(w)
		sumOpen += float64(op)
		nb++
	}
	backlog := map[string]any{
		"steps_waiting_max": maxAct, "steps_waiting_mean": r1(sumAct / float64(nb)),
		"wts_waiting_max": maxWT, "wts_waiting_mean": r1(sumWT / float64(nb)),
		"open_runs_max": maxOpen, "open_runs_mean": r1(sumOpen / float64(nb)),
	}

	// ---------------------------------------------------------- Postgres
	span := float64(in.cpuEnd.T-in.cpuStart.T) / 1000
	var calls, stmtMs float64
	for _, s := range in.statements {
		calls += s.Calls
		stmtMs += s.TotalMs
	}
	nOK := math.Max(1, float64(len(ok)))
	var top []map[string]any
	for i, s := range in.statements {
		if i >= 15 {
			break
		}
		q := s.Query
		if len(q) > 220 {
			q = q[:220] + "…"
		}
		top = append(top, map[string]any{
			"db": s.DB, "query": q, "calls": s.Calls, "per_s": r1(s.Calls / span), "per_run": r2(s.Calls / nOK),
			"mean_ms": r3(s.MeanMs), "total_s": r2(s.TotalMs / 1000), "share_pct": r1(100 * s.TotalMs / stmtMs),
		})
	}
	var act2 []activitySample
	for _, a := range in.samples.Activity {
		if a.T*1e6 >= firstStart && a.T*1e6 <= lastClose {
			act2 = append(act2, a)
		}
	}
	waitTotals := map[string]float64{}
	var idleTx, maxConns float64
	for _, a := range act2 {
		for k, v := range a.Waits {
			waitTotals[k] += float64(v)
		}
		idleTx += float64(a.IdleInTx)
		maxConns = math.Max(maxConns, float64(a.Conns))
	}
	na := math.Max(1, float64(len(act2)))
	busy := 0.0
	type kv struct {
		K string
		V float64
	}
	var waits []kv
	for k, v := range waitTotals {
		busy += v / na
		waits = append(waits, kv{k, r2(v / na)})
	}
	sort.Slice(waits, func(i, j int) bool { return waits[i].V > waits[j].V })
	var waitList []map[string]any
	for _, w := range waits {
		waitList = append(waitList, map[string]any{"wait": w.K, "backends": w.V})
	}
	d := func(m1, m0 dbCount, k string) float64 { return m1[k] - m0[k] }
	commits := d(in.dbAfter, in.dbBefore, "xact_commit")
	pg := map[string]any{
		"queries_per_s":        r1(calls / span),
		"queries_per_run":      r1(calls / nOK),
		"commits_per_s":        r1(commits / span),
		"commits_per_run":      r1(commits / nOK),
		"rollbacks":            d(in.dbAfter, in.dbBefore, "xact_rollback"),
		"tup_inserted_per_run": r1(d(in.dbAfter, in.dbBefore, "tup_inserted") / nOK),
		"tup_updated_per_run":  r1(d(in.dbAfter, in.dbBefore, "tup_updated") / nOK),
		"tup_deleted_per_run":  r1(d(in.dbAfter, in.dbBefore, "tup_deleted") / nOK),
		"wal_kb_per_run":       r1(d(in.walAfter, in.walBefore, "wal_bytes") / 1024 / nOK),
		"wal_mb_per_s":         r1(d(in.walAfter, in.walBefore, "wal_bytes") / 1048576 / span),
		"statement_time_s":     r1(stmtMs / 1000),
		"busy_backends_mean":   r2(busy),
		"idle_in_tx_mean":      r2(idleTx / na),
		"connections_max":      maxConns,
		"waits_mean":           waitList,
		"top":                  top,
	}

	// ---------------------------------------------------------- CPU
	// Cores used per container (cgroup counters). With --after-done, "cores"
	// counts only the busy windows (each batch's start to its last run's
	// close), reading the 1 s samples' counters interpolated at the windows'
	// edges; "cores_elapsed" is over the whole scenario, pauses included.
	// Otherwise both are over the whole scenario.
	snaps := append([]cpuSnap{in.cpuStart}, in.samples.CPU...)
	snaps = append(snaps, in.cpuEnd)
	sort.Slice(snaps, func(i, j int) bool { return snaps[i].T < snaps[j].T })
	busySpan := 0.0
	for _, w := range busyWindows {
		busySpan += float64(w[1]-w[0]) / 1000
	}
	busyCores := func(name string) (float64, bool) {
		used := 0.0
		for _, w := range busyWindows {
			u0, ok0 := usageAt(snaps, name, w[0])
			u1, ok1 := usageAt(snaps, name, w[1])
			if !ok0 || !ok1 {
				return 0, false
			}
			used += (u1 - u0) / 1e6
		}
		return used / busySpan, busySpan > 0
	}
	cpu := map[string]any{}
	for name := range in.cpuEnd.Stat {
		a, b := in.cpuStart.Stat[name], in.cpuEnd.Stat[name]
		if a == nil || b == nil {
			continue
		}
		cores := (b["usage_usec"] - a["usage_usec"]) / 1e6 / span
		elapsed := cores
		if o.AfterDone {
			if c, ok := busyCores(name); ok {
				cores = c
			}
		}
		m := map[string]any{
			"cores":             r2(cores),
			"cores_elapsed":     r2(elapsed),
			"throttled_periods": b["nr_throttled"] - a["nr_throttled"],
			"throttled_s":       r2((b["throttled_usec"] - a["throttled_usec"]) / 1e6),
		}
		peak := 0.0
		for i := 1; i < len(in.samples.CPU); i++ {
			x, y := in.samples.CPU[i-1], in.samples.CPU[i]
			if x.Stat[name] == nil || y.Stat[name] == nil {
				continue
			}
			dt := float64(y.T-x.T) / 1000
			peak = math.Max(peak, (y.Stat[name]["usage_usec"]-x.Stat[name]["usage_usec"])/1e6/dt)
		}
		m["peak_1s"] = r2(peak)
		if id := in.ids[name]; id != "" {
			if b, err := os.ReadFile(cgroupFile(id, "memory.peak")); err == nil {
				var v float64
				fmt.Sscan(string(b), &v)
				m["memory_peak_mb"] = math.Round(v / 1048576)
			}
			if ev := readKV(cgroupFile(id, "memory.events")); ev != nil {
				m["oom_kills"] = ev["oom_kill"]
			}
		}
		cpu[name] = m
	}
	// The split by process: with --after-done, each busy window's, averaged
	// weighted by its length, as "cores" above.
	if o.AfterDone {
		cpu["engine_processes"] = combineProcesses(busyWindows)
	} else {
		cpu["engine_processes"] = engineProcesses(in.cpuStart.T, in.cpuEnd.T)
	}

	// ---------------------------------------------------------- series
	var series []seriesPoint
	for t := firstStart; t <= lastClose+1e9; t += 1e9 {
		p := seriesPoint{S: int((t - firstStart) / 1e9), Cores: map[string]float64{}}
		p.RunsStarted = cRunStart.at(t+1e9) - cRunStart.at(t)
		p.RunsDone = cRunClose.at(t+1e9) - cRunClose.at(t)
		p.StepsStarted = cActStart.at(t+1e9) - cActStart.at(t)
		p.ActWaiting = actWaiting(t + 1e9)
		p.WTWaiting = cWTSched.at(t+1e9) - cWTStart.at(t+1e9)
		p.OpenRuns = cRunStart.at(t+1e9) - cRunClose.at(t+1e9)
		p.SlotsInUse = r1(meanCol(filterSamples(act.Samples, t, t+1e9), 1))
		var pgb, n float64
		for _, a := range act2 {
			if a.T*1e6 >= t && a.T*1e6 < t+1e9 {
				n++
				for _, v := range a.Waits {
					pgb += float64(v)
				}
			}
		}
		if n > 0 {
			p.PgBusy = r1(pgb / n)
		}
		for i := 1; i < len(in.samples.CPU); i++ {
			x, y := in.samples.CPU[i-1], in.samples.CPU[i]
			if y.T*1e6 <= t || x.T*1e6 >= t+1e9 {
				continue
			}
			dt := float64(y.T-x.T) / 1000
			for name := range y.Stat {
				if x.Stat[name] != nil {
					p.Cores[name] = r2((y.Stat[name]["usage_usec"] - x.Stat[name]["usage_usec"]) / 1e6 / dt)
				}
			}
			break
		}
		series = append(series, p)
	}

	return result{
		Summary: summary{
			Label: o.Label, Options: o, RunsOK: len(ok), RunsExpected: o.Batches * o.BatchSize, Problems: pr,
			Seconds: r1(seconds), ElapsedS: r1(elapsed), RunsPerS: r1(runsPerS), StepsPerS: r1(runsPerS * float64(nSteps)),
			LatencyMs: distOf(latency), Batches: perBatch, Submit: in.batches, Hops: hopDists, PerStep: perStepOut,
			Slots: slotOut, WorkflowTasks: wtOut, Backlog: backlog, Postgres: pg, CPU: cpu,
			Temporal: temporalMetrics(in.metricsBefore, in.metricsAfter, len(ok)),
			Memory:   memoryOf(in.samples.CPU),
			Parallel: parOut,
		},
		Series: series,
	}
}

// memoryOf gives each container's memory over the samples, in MB: the mean
// and peak of each field cpuSnapshot reads.
func memoryOf(snaps []cpuSnap) map[string]any {
	sum := map[string]map[string]float64{}
	peak := map[string]map[string]float64{}
	n := map[string]float64{}
	for _, s := range snaps {
		for name, m := range s.Mem {
			if sum[name] == nil {
				sum[name], peak[name] = map[string]float64{}, map[string]float64{}
			}
			n[name]++
			for k, v := range m {
				sum[name][k] += v
				peak[name][k] = math.Max(peak[name][k], v)
			}
		}
	}
	out := map[string]any{}
	for name, s := range sum {
		o := map[string]float64{"samples": n[name]}
		for k, v := range s {
			o[k+"_mean_mb"] = r1(v / n[name] / 1048576)
			o[k+"_peak_mb"] = r1(peak[name][k] / 1048576)
		}
		out[name] = o
	}
	return out
}

func usToMs(v []int32) []float64 {
	out := make([]float64, len(v))
	for i, x := range v {
		out[i] = float64(x) / 1000
	}
	return out
}

func filterSamples(v [][3]int64, fromNs, toNs int64) [][3]int64 {
	var out [][3]int64
	for _, s := range v {
		if t := s[0] * 1e6; t >= fromNs && t < toNs {
			out = append(out, s)
		}
	}
	return out
}

// temporalMetrics digests the change in the server's Prometheus metrics over
// the scenario: for each service, request counts and mean latency by
// operation for its RPCs and its persistence calls.
func temporalMetrics(before, after map[string]float64, runs int) map[string]any {
	type agg struct{ count, sum float64 }
	groups := map[string]map[string]*agg{}
	addTo := func(group, key string, isCount bool, v float64) {
		if groups[group] == nil {
			groups[group] = map[string]*agg{}
		}
		a := groups[group][key]
		if a == nil {
			a = &agg{}
			groups[group][key] = a
		}
		if isCount {
			a.count += v
		} else {
			a.sum += v
		}
	}
	for key, v := range after {
		delta := v - before[key]
		if delta == 0 {
			continue
		}
		svc, name, labels := splitSeries(key)
		for _, fam := range []string{"persistence_latency", "service_latency", "task_latency", "task_latency_queue",
			"task_latency_processing", "task_latency_schedule", "lock_latency", "cache_latency"} {
			if name == fam+"_count" || name == fam+"_sum" {
				op := labels["operation"]
				if t := labels["task_type"]; t != "" {
					op += "/" + t
				}
				addTo(svc+" "+fam, op, strings.HasSuffix(name, "_count"), delta)
			}
		}
	}
	out := map[string]any{}
	for group, ops := range groups {
		var rows []map[string]any
		for op, a := range ops {
			if a.count == 0 {
				continue
			}
			rows = append(rows, map[string]any{
				"op": op, "count": a.count, "per_run": r2(a.count / math.Max(1, float64(runs))),
				"mean_ms": r3(1000 * a.sum / a.count), "total_s": r2(a.sum),
			})
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i]["total_s"].(float64) > rows[j]["total_s"].(float64) })
		if len(rows) > 20 {
			rows = rows[:20]
		}
		out[group] = rows
	}
	return out
}

// chainHops splits a chain run's time: waiting for step1, each hop between
// steps, and the finish.
func chainHops(r *runRec, B int64, add func(string, int64)) {
	nSteps := len(chain.Steps)
	a1 := r.Acts[0]
	wt1 := r.WTByDone[a1.ByWT]
	add("to_step1", a1.Out.Start-B)
	add("to_step1.intake", r.Started-B)
	add("to_step1.wt_queue", wt1.Started-r.Started)
	add("to_step1.wt_run", wt1.Completed-wt1.Started)
	add("to_step1.step_queue", a1.Started-a1.Scheduled)
	add("to_step1.pickup", a1.Out.Start-a1.Started)
	for k := 1; k < nSteps; k++ {
		prev, cur := r.Acts[k-1], r.Acts[k]
		wt := r.WTByDone[cur.ByWT]
		name := fmt.Sprintf("%s_%s", chain.Steps[k-1], chain.Steps[k])
		add(name, cur.Out.Start-prev.Out.End)
		add("hop", cur.Out.Start-prev.Out.End)
		add("hop.respond", prev.Completed-prev.Out.End)
		add("hop.wt_queue", wt.Started-prev.Completed)
		add("hop.wt_run", wt.Completed-wt.Started)
		add("hop.step_queue", cur.Started-cur.Scheduled)
		add("hop.pickup", cur.Out.Start-cur.Started)
	}
	addFinish(r, r.Acts[nSteps-1], add)
	add("step1_to_close", r.Closed-a1.Out.Start)
}

// addFinish splits the time from the last step's end to the run recorded
// finished.
func addFinish(r *runRec, last *actRec, add func(string, int64)) {
	wtEnd := r.WTByDone[r.ClosedBy]
	add("finish", r.Closed-last.Out.End)
	add("finish.respond", last.Completed-last.Out.End)
	add("finish.wt_queue", wtEnd.Started-last.Completed)
	add("finish.wt_run", r.Closed-wtEnd.Started)
}

// actsByType is a run's activities by step name.
func actsByType(r *runRec) map[string]*actRec {
	m := map[string]*actRec{}
	for _, a := range r.Acts {
		m[a.Type] = a
	}
	return m
}

// checkParallel checks a run of the Parallel workflow: a, b, c and d each
// scheduled once and completed on its first dispatch's execution, each run
// exactly once by the worker and returning the trail it should; b and c each
// started after a ended, and d after both ended, by the steps' own clocks and
// by the history's. The caller checks the final state.
func checkParallel(r *runRec, execs map[string]int, pr *problems, ex func(string)) bool {
	if len(r.Acts) != len(chain.ParallelSteps) || strings.Join(r.Trail, ",") != "a,b,c,d" {
		return false
	}
	m := actsByType(r)
	trails := map[string]string{"a": "a", "b": "a,b", "c": "a,c", "d": "a,b,c,d"}
	for _, s := range chain.ParallelSteps {
		a := m[s]
		if a == nil || a.Outcome != "completed" || a.Out.Run != r.ID || strings.Join(a.Out.Trail, ",") != trails[s] ||
			execs[r.ID+"/"+s] != 1 || a.Started == 0 || a.Completed == 0 || r.WTByDone[a.ByWT] == nil {
			return false
		}
	}
	a, b, c, d := m["a"], m["b"], m["c"], m["d"]
	for _, x := range []*actRec{b, c} {
		if x.Out.Start < a.Out.End || x.Scheduled < a.Completed {
			return false
		}
	}
	if d.Out.Start < max(b.Out.End, c.Out.End) || d.Scheduled < max(b.Completed, c.Completed) {
		return false
	}
	if r.WTByDone[r.ClosedBy] == nil {
		return false
	}
	for _, s := range chain.ParallelSteps {
		if m[s].Attempt > 1 {
			pr.RedispatchedSteps++
			ex(fmt.Sprintf("%s %s ran as attempt %d", r.ID, s, m[s].Attempt))
		}
	}
	return true
}

// parallelHops splits a Parallel run's time: waiting for a; the fork, from
// a's end to b's and c's starts; the join, from the later of b and c ending
// to d's start, and the earlier one's wait for the later; and the finish. It
// returns how long b's and c's code overlapped (negative if they didn't) and
// the gap between their starts, in ns.
func parallelHops(r *runRec, B int64, add func(string, int64)) (overlap, startGap int64) {
	m := actsByType(r)
	a, b, c, d := m["a"], m["b"], m["c"], m["d"]
	wtA := r.WTByDone[a.ByWT]
	add("to_a", a.Out.Start-B)
	add("to_a.intake", r.Started-B)
	add("to_a.wt_queue", wtA.Started-r.Started)
	add("to_a.wt_run", wtA.Completed-wtA.Started)
	add("to_a.step_queue", a.Started-a.Scheduled)
	add("to_a.pickup", a.Out.Start-a.Started)

	// The fork: the workflow task after a's completion schedules b and c.
	wtF := r.WTByDone[b.ByWT]
	add("fork.respond", a.Completed-a.Out.End)
	add("fork.wt_queue", wtF.Started-a.Completed)
	add("fork.wt_run", wtF.Completed-wtF.Started)
	for _, x := range []*actRec{b, c} {
		add("a_"+x.Type, x.Out.Start-a.Out.End)
		add("fork", x.Out.Start-a.Out.End)
		add("fork.step_queue", x.Started-x.Scheduled)
		add("fork.pickup", x.Out.Start-x.Started)
	}

	// The join: d is scheduled once the later of b and c has completed.
	later := b
	if c.Completed > b.Completed {
		later = c
	}
	wtJ := r.WTByDone[d.ByWT]
	add("join", d.Out.Start-max(b.Out.End, c.Out.End))
	add("join.wait", max(b.Out.End, c.Out.End)-min(b.Out.End, c.Out.End))
	add("join.respond", later.Completed-later.Out.End)
	add("join.wt_queue", wtJ.Started-later.Completed)
	add("join.wt_run", wtJ.Completed-wtJ.Started)
	add("join.step_queue", d.Started-d.Scheduled)
	add("join.pickup", d.Out.Start-d.Started)

	addFinish(r, d, add)
	add("a_to_close", r.Closed-a.Out.Start)

	overlap = min(b.Out.End, c.Out.End) - max(b.Out.Start, c.Out.Start)
	startGap = max(b.Out.Start, c.Out.Start) - min(b.Out.Start, c.Out.Start)
	return overlap, startGap
}

// savedReplies is whether a run's final state holds, under "replies", the
// replies b and c (step2 and step3) received from llmstub (LLMSTUB=true):
// two strings, neither empty.
func savedReplies(state map[string]any) bool {
	replies, _ := state["replies"].(map[string]any)
	b, _ := replies["b"].(string)
	c, _ := replies["c"].(string)
	return len(replies) == 2 && b != "" && c != ""
}

// withoutReplies is state less its "replies", which savedReplies checks.
func withoutReplies(state map[string]any) map[string]any {
	if _, ok := state["replies"]; !ok {
		return state
	}
	out := map[string]any{}
	for k, v := range state {
		if k != "replies" {
			out[k] = v
		}
	}
	return out
}

// usageAt is a container's cgroup usage_usec at Unix ms t, interpolated
// between the samples around it (snaps sorted by time).
func usageAt(snaps []cpuSnap, name string, t int64) (float64, bool) {
	i := sort.Search(len(snaps), func(i int) bool { return snaps[i].T >= t })
	switch {
	case len(snaps) < 2:
		return 0, false
	case i == 0:
		i = 1
	case i == len(snaps):
		i = len(snaps) - 1
	}
	a, b := snaps[i-1], snaps[i]
	if a.Stat[name] == nil || b.Stat[name] == nil {
		return 0, false
	}
	f := 0.0
	if b.T != a.T {
		f = math.Min(1, math.Max(0, float64(t-a.T)/float64(b.T-a.T)))
	}
	return a.Stat[name]["usage_usec"] + f*(b.Stat[name]["usage_usec"]-a.Stat[name]["usage_usec"]), true
}

// combineProcesses is engineProcesses over each window, as one: each
// process's cores the mean weighted by its window's seconds, its largest
// RSS the largest of any window, and window_s the windows' seconds summed.
func combineProcesses(windows [][2]int64) map[string]map[string]float64 {
	out := map[string]map[string]float64{}
	for _, w := range windows {
		for role, m := range engineProcesses(w[0], w[1]) {
			o := out[role]
			if o == nil {
				o = map[string]float64{}
				out[role] = o
			}
			o["cores"] += m["cores"] * m["window_s"]
			o["rss_max_mb"] = math.Max(o["rss_max_mb"], m["rss_max_mb"])
			o["window_s"] += m["window_s"]
		}
	}
	for _, o := range out {
		if o["window_s"] > 0 {
			o["cores"] = r2(o["cores"] / o["window_s"])
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
