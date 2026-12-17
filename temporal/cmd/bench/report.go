package main

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"temporalbench/chain"
)

// reportMain prints result files as Markdown tables, one column per file.
func reportMain(files []string) error {
	var rs []summary
	var names []string
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			return err
		}
		var r result
		if err := json.Unmarshal(b, &r); err != nil {
			return fmt.Errorf("%s: %w", f, err)
		}
		rs = append(rs, r.Summary)
		names = append(names, strings.TrimSuffix(filepath.Base(f), ".json"))
	}
	if len(rs) == 0 {
		return fmt.Errorf("no result files")
	}
	p := &printer{rs: rs}

	fmt.Print("### Results\n\n")
	for i, r := range rs {
		fmt.Printf("- **%s**: `%s`\n", colName(i), names[i])
		_ = r
	}
	fmt.Println()
	p.header("")
	p.row("Runs finished", func(s summary) string {
		return fmt.Sprintf("%s of %s", n0(float64(s.RunsOK)), n0(float64(s.RunsExpected)))
	})
	p.row("Missing / duplicated / failed / wrong order", func(s summary) string {
		q := s.Problems
		return fmt.Sprintf("%d / %d / %d / %d", q.Missing, q.ExtraExecutions, q.Failed, q.WrongOrderCount)
	})
	p.row("Final states checked (wrong)", func(s summary) string {
		if s.Problems.StatesChecked == 0 && s.Problems.WrongState == 0 {
			return "–"
		}
		return fmt.Sprintf("%s (%d)", n0(float64(s.Problems.StatesChecked)), s.Problems.WrongState)
	})
	p.row("Steps run as attempt 2+ (first dispatch lost, re-dispatched after its timeout)", func(s summary) string {
		return fmt.Sprint(s.Problems.RedispatchedSteps)
	})
	p.row("Workflow tasks failed or timed out", func(s summary) string {
		if s.Problems.WTNotCompleted == 0 {
			return "0"
		}
		return fmt.Sprintf("%d (%s)", s.Problems.WTNotCompleted, strings.Join(s.Problems.WTNotCompletedBy, ", "))
	})
	p.row("All done in", func(s summary) string { return fmt.Sprintf("%.1f s", s.Seconds) })
	p.row("Runs/s (steps/s)", func(s summary) string { return fmt.Sprintf("%.1f (%s)", s.RunsPerS, n0(s.StepsPerS)) })
	p.row("Latency p50 / p90 / p99 / max", func(s summary) string {
		l := s.LatencyMs
		return fmt.Sprintf("%.1f / %.1f / %.1f / %.1f s", l.P50/1000, l.P90/1000, l.P99/1000, l.Max/1000)
	})
	p.row("Rounds submitted in", func(s summary) string {
		var v []string
		for _, b := range s.Submit {
			v = append(v, fmt.Sprintf("%.1f", float64(b.SubmittedMs)/1000))
		}
		return strings.Join(v, " / ") + " s"
	})
	p.row("Start calls failed", func(s summary) string {
		var n int64
		for _, b := range s.Submit {
			n += b.Failed
		}
		return fmt.Sprint(n)
	})
	fmt.Println()

	fmt.Print("### Where a run's time goes\n\np50 (mean), ms, from the run's own round start:\n\n")
	p.header("")
	hop := func(label, key string) {
		p.row(label, func(s summary) string {
			d := s.Hops[key]
			if d == nil {
				return "–"
			}
			return fmt.Sprintf("%s (%s)", ms1(d.P50), ms1(d.Mean))
		})
	}
	var anyChain, anyParallel bool
	for _, s := range rs {
		if s.Options.Workflow == chain.ParallelWorkflowType {
			anyParallel = true
		} else {
			anyChain = true
		}
	}
	if anyParallel {
		hop("Round start → run created (StartWorkflowExecution)", "to_a.intake")
		hop("Created → first workflow task starts", "to_a.wt_queue")
		hop("First workflow task (worker, schedules a)", "to_a.wt_run")
		hop("a scheduled → dispatched to the worker", "to_a.step_queue")
		hop("Dispatched → a's code starts", "to_a.pickup")
		hop("**= waiting for a**", "to_a")
		hop("a → b", "a_b")
		hop("a → c", "a_c")
		hop("… fork: a's end → its completion recorded", "fork.respond")
		hop("… fork: completion → workflow task starts", "fork.wt_queue")
		hop("… fork: workflow task (worker, schedules b and c)", "fork.wt_run")
		hop("… fork: b or c scheduled → dispatched", "fork.step_queue")
		hop("… fork: dispatched → b's or c's code starts", "fork.pickup")
		hop("Join: the earlier of b and c's end → the later's end", "join.wait")
		hop("Join: the later of b and c's end → d starts", "join")
		hop("… join: the later's completion recorded", "join.respond")
		hop("… join: completion → workflow task starts", "join.wt_queue")
		hop("… join: workflow task (worker, schedules d)", "join.wt_run")
		hop("… join: d scheduled → dispatched", "join.step_queue")
		hop("… join: dispatched → d's code starts", "join.pickup")
		hop("d's end → run recorded finished", "finish")
		hop("… d's completion recorded", "finish.respond")
		hop("… completion → last workflow task starts", "finish.wt_queue")
		hop("… last workflow task (worker)", "finish.wt_run")
		hop("a's start → run finished", "a_to_close")
		p.row("b and c overlapping, mean / p50 / min ms", func(s summary) string {
			d := dget(s.Parallel, "bc_overlap_ms")
			if d.N == 0 {
				return "–"
			}
			return fmt.Sprintf("%s / %s / %s", ms2(d.Mean), ms2(d.P50), ms2(d.Min))
		})
		p.row("Runs whose b and c overlapped", func(s summary) string {
			if s.Parallel == nil {
				return "–"
			}
			return fmt.Sprintf("%v %%", s.Parallel["bc_concurrent_pct"])
		})
		p.row("Gap between b's and c's starts, mean / p99 ms", func(s summary) string {
			d := dget(s.Parallel, "bc_start_gap_ms")
			if d.N == 0 {
				return "–"
			}
			return fmt.Sprintf("%s / %s", ms2(d.Mean), ms2(d.P99))
		})
	}
	if anyChain {
		hop("Round start → run created (StartWorkflowExecution)", "to_step1.intake")
		hop("Created → first workflow task starts", "to_step1.wt_queue")
		hop("First workflow task (worker, schedules step1)", "to_step1.wt_run")
		hop("step1 scheduled → dispatched to the worker", "to_step1.step_queue")
		hop("Dispatched → step1's code starts", "to_step1.pickup")
		hop("**= waiting for step1**", "to_step1")
		hop("step1 → step2", "step1_step2")
		hop("step2 → step3", "step2_step3")
		hop("step3 → step4", "step3_step4")
		hop("… a hop: step's end → its completion recorded", "hop.respond")
		hop("… a hop: completion → workflow task starts", "hop.wt_queue")
		hop("… a hop: workflow task (worker)", "hop.wt_run")
		hop("… a hop: next step scheduled → dispatched", "hop.step_queue")
		hop("… a hop: dispatched → next step's code starts", "hop.pickup")
		hop("step4's end → run recorded finished", "finish")
		hop("… step4's completion recorded", "finish.respond")
		hop("… completion → last workflow task starts", "finish.wt_queue")
		hop("… last workflow task (worker)", "finish.wt_run")
		hop("step1's start → run finished", "step1_to_close")
	}
	fmt.Println()

	fmt.Print("### Per step, and the worker's slots\n\n")
	p.header("")
	p.row("Step's code, mean (of which the 10 ms sleep)", func(s summary) string {
		return fmt.Sprintf("%s (%s) ms", ms2(dget(s.Slots, "activity_ms").Mean), ms2(dget(s.Slots, "sleep_ms").Mean))
	})
	p.row("Activity slot held per step, mean / p50 / p99", func(s summary) string {
		d := dget(s.Slots, "held_ms")
		return fmt.Sprintf("%s / %s / %s ms", ms2(d.Mean), ms2(d.P50), ms2(d.P99))
	})
	p.row("… of which the sleep", func(s summary) string { return fmt.Sprintf("%v %%", s.Slots["sleep_share_pct"]) })
	p.row("Slots in use, mean (while steps waited)", func(s summary) string {
		return fmt.Sprintf("%v (%v) of %v", s.Slots["in_use_mean"], s.Slots["in_use_while_backlogged"], s.Slots["slots"])
	})
	p.row("A freed slot's wait for its next step, mean / p50 / p99", func(s summary) string {
		d := dget(s.Slots, "freed_slot_wait_ms")
		return fmt.Sprintf("%s / %s / %s ms", ms2(d.Mean), ms2(d.P50), ms2(d.P99))
	})
	p.row("Idle slot time per step while steps waited (Little's law)", func(s summary) string {
		return fmt.Sprintf("%v ms", s.Slots["idle_slot_ms_per_step"])
	})
	p.row("Steps dispatched eagerly", func(s summary) string {
		return fmt.Sprintf("%v (%v %%)", n0(num(s.Slots["eager_tasks"])), s.Slots["eager_share_pct"])
	})
	p.row("Most steps waiting / mean", func(s summary) string {
		return fmt.Sprintf("%s / %s", n0(num(s.Backlog["steps_waiting_max"])), n0(num(s.Backlog["steps_waiting_mean"])))
	})
	p.row("Workflow tasks per run; held mean / p99", func(s summary) string {
		d := dget(s.WorkflowTasks, "held_ms")
		return fmt.Sprintf("%v; %s / %s ms", s.WorkflowTasks["tasks_per_run"], ms2(d.Mean), ms2(d.P99))
	})
	p.row("Workflow task slots in use, mean", func(s summary) string { return fmt.Sprint(s.WorkflowTasks["in_use_mean"]) })
	p.row("Polls outstanding, mean: workflow / activity", func(s summary) string {
		return fmt.Sprintf("%v / %v", s.WorkflowTasks["polls_outstanding_mean"], s.Slots["polls_outstanding_mean"])
	})
	fmt.Println()

	fmt.Print("### Postgres\n\n")
	p.header("")
	p.row("Queries/s (per run)", func(s summary) string {
		return fmt.Sprintf("%s (%v)", n0(num(s.Postgres["queries_per_s"])), s.Postgres["queries_per_run"])
	})
	p.row("Commits/s (per run)", func(s summary) string {
		return fmt.Sprintf("%s (%v)", n0(num(s.Postgres["commits_per_s"])), s.Postgres["commits_per_run"])
	})
	p.row("Rows inserted / updated / deleted per run", func(s summary) string {
		return fmt.Sprintf("%v / %v / %v", s.Postgres["tup_inserted_per_run"], s.Postgres["tup_updated_per_run"], s.Postgres["tup_deleted_per_run"])
	})
	p.row("WAL per run", func(s summary) string { return fmt.Sprintf("%v KB", s.Postgres["wal_kb_per_run"]) })
	p.row("Busy backends, mean (idle in transaction)", func(s summary) string {
		return fmt.Sprintf("%v (%v)", s.Postgres["busy_backends_mean"], s.Postgres["idle_in_tx_mean"])
	})
	p.row("Connections, most", func(s summary) string { return fmt.Sprint(s.Postgres["connections_max"]) })
	p.row("Busy by wait event, mean", func(s summary) string {
		var v []string
		ws, _ := s.Postgres["waits_mean"].([]any)
		for i, w := range ws {
			if i >= 5 {
				break
			}
			m := w.(map[string]any)
			v = append(v, fmt.Sprintf("%v %v", strings.TrimPrefix(fmt.Sprint(m["wait"]), "LWLock:"), m["backends"]))
		}
		return strings.Join(v, ", ")
	})
	fmt.Println()

	fmt.Printf("Top statements by total time, %s:\n\n", colName(0))
	fmt.Println("| DB | Statement | Calls/s | Per run | Mean ms | Total s | Share |")
	fmt.Println("|---|---|---|---|---|---|---|")
	if top, ok := rs[0].Postgres["top"].([]any); ok {
		for i, t := range top {
			if i >= 10 {
				break
			}
			m := t.(map[string]any)
			fmt.Printf("| %v | `%v` | %s | %v | %v | %v | %v %% |\n", m["db"], strings.ReplaceAll(fmt.Sprint(m["query"]), "|", "\\|"),
				n0(num(m["per_s"])), m["per_run"], m["mean_ms"], m["total_s"], m["share_pct"])
		}
	}
	fmt.Println()

	fmt.Print("### CPU\n\nCores used over the whole scenario, with the peak 1 s in brackets:\n\n")
	p.header("Container")
	for _, c := range []string{"engine", "postgres", "loadgen"} {
		c := c
		p.row(c, func(s summary) string {
			m, _ := s.CPU[c].(map[string]any)
			if m == nil {
				return "–"
			}
			return fmt.Sprintf("%v (%v)", m["cores"], m["peak_1s"])
		})
		if c == "engine" {
			for _, role := range []string{"history", "matching", "frontend", "worker", "bench-worker"} {
				role := role
				p.row("… "+role, func(s summary) string {
					ep, _ := s.CPU["engine_processes"].(map[string]any)
					m, _ := ep[role].(map[string]any)
					if m == nil {
						return "–"
					}
					return fmt.Sprintf("%v (%v MB)", m["cores"], m["rss_max_mb"])
				})
			}
		}
	}
	p.row("engine throttled", func(s summary) string {
		m, _ := s.CPU["engine"].(map[string]any)
		return fmt.Sprintf("%v periods, %v s", m["throttled_periods"], m["throttled_s"])
	})
	p.row("engine memory peak", func(s summary) string {
		m, _ := s.CPU["engine"].(map[string]any)
		return fmt.Sprintf("%v MB, %v OOM kills", m["memory_peak_mb"], m["oom_kills"])
	})
	fmt.Println()

	fmt.Printf("### Temporal's own metrics, %s\n\n", colName(0))
	groups := make([]string, 0, len(rs[0].Temporal))
	for g := range rs[0].Temporal {
		groups = append(groups, g)
	}
	sort.Strings(groups)
	for _, g := range groups {
		rows, _ := rs[0].Temporal[g].([]any)
		if len(rows) == 0 {
			continue
		}
		fmt.Printf("%s:\n\n| Operation | Per run | Mean ms | Total s |\n|---|---|---|---|\n", g)
		for i, r := range rows {
			if i >= 10 {
				break
			}
			m := r.(map[string]any)
			fmt.Printf("| %v | %v | %v | %v |\n", m["op"], m["per_run"], m["mean_ms"], m["total_s"])
		}
		fmt.Println()
	}
	return nil
}

type printer struct{ rs []summary }

func colName(i int) string { return fmt.Sprintf("Run %d", i+1) }

func (p *printer) header(first string) {
	fmt.Printf("| %s |", first)
	for i := range p.rs {
		fmt.Printf(" %s |", colName(i))
	}
	fmt.Print("\n|---|")
	for range p.rs {
		fmt.Print("---|")
	}
	fmt.Println()
}

func (p *printer) row(label string, f func(summary) string) {
	fmt.Printf("| %s |", label)
	for _, s := range p.rs {
		fmt.Printf(" %s |", f(s))
	}
	fmt.Println()
}

// dget reads a distribution stored under key in a decoded map.
func dget(m map[string]any, key string) dist {
	var d dist
	b, _ := json.Marshal(m[key])
	_ = json.Unmarshal(b, &d)
	return d
}

func num(v any) float64 {
	switch x := v.(type) {
	case float64:
		return x
	case int:
		return float64(x)
	case int64:
		return float64(x)
	}
	return math.NaN()
}

// n0 formats a number with thousands separators and no decimals.
func n0(x float64) string {
	if math.IsNaN(x) {
		return "–"
	}
	s := fmt.Sprintf("%.0f", x)
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	var out []byte
	for i := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			out = append(out, ',')
		}
		out = append(out, s[i])
	}
	if neg {
		return "-" + string(out)
	}
	return string(out)
}

// ms1 formats milliseconds: as seconds from 1 s up, else as ms.
func ms1(x float64) string {
	if x >= 1000 {
		return fmt.Sprintf("%.1f s", x/1000)
	}
	return fmt.Sprintf("%.1f ms", x)
}

func ms2(x float64) string { return fmt.Sprintf("%.2f", x) }
