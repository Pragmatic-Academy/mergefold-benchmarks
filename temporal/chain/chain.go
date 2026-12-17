// Package chain is the benchmark's workflow: step1 → step2 → step3 → step4,
// each step an activity of its own that sleeps 10 ms (standing in for an API
// call) and does nothing else. The workflow schedules each step once the one
// before it has completed, so every step is a task the server schedules,
// dispatches through matching and records in the run's history.
package chain

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

const (
	// TaskQueue is the task queue the workflow and its activities run on.
	TaskQueue = "chain4"
	// WorkflowType is the workflow's registered name.
	WorkflowType = "Chain4"
	// Sleep is each step's stand-in for an API call.
	Sleep = 10 * time.Millisecond
)

// Steps are the activities, in the order the workflow runs them; each is
// registered under its own name, so the history shows which step is which.
var Steps = []string{"step1", "step2", "step3", "step4"}

// StateWorkflowType is StateWorkflow's registered name.
const StateWorkflowType = "Chain4State"

// StepInput is what the workflow passes to a step: the run's id and the
// steps run so far. With State, the step also returns what it writes to the
// run's state (Writes).
type StepInput struct {
	Run   string   `json:"run"`
	Trail []string `json:"trail"`
	State bool     `json:"state,omitempty"`
	// The run's state as the step receives it: ParallelWorkflow passes it to
	// d, which checks it holds b's and c's writes before writing its own.
	Current map[string]any `json:"current,omitempty"`
	// With an LLM: the replies b and c received, which d saves to the run's
	// state.
	Replies map[string]string `json:"replies,omitempty"`
}

// Writes is what each step writes to its run's state in the state-writes
// benchmark, the same in every engine (see langgraph/bench.py): step1 a map and step2 a list, which step3 and
// step4 overwrite, each replacing the key's whole value.
func Writes(step string) map[string]any {
	switch step {
	case "step1", "a":
		return map[string]any{"map": map[string]any{"a": 1, "b": 2, "c": 3}}
	case "step2", "b":
		return map[string]any{"list": []any{1, 2, 3}}
	case "step3", "c":
		return map[string]any{"map": map[string]any{"a": 10, "b": 20, "c": 30}}
	case "step4", "d":
		return map[string]any{"list": []any{10, 20, 30}}
	}
	return nil
}

// FinalState is a run's state once every step has written: step3's map and
// step4's list (in the parallel workflow, c's map and d's list: the same).
func FinalState() map[string]any {
	return map[string]any{"map": Writes("step3")["map"], "list": Writes("step4")["list"]}
}

// StateResult is what StateWorkflow returns: the trail, and the run's state.
type StateResult struct {
	Trail []string       `json:"trail"`
	State map[string]any `json:"state"`
}

// StepOutput is what a step returns: the trail with its own name added, and
// its own clock readings, in Unix nanoseconds.
type StepOutput struct {
	Run        string   `json:"run"`
	Trail      []string `json:"trail"`
	Start      int64    `json:"start"`
	SleepStart int64    `json:"sleep_start"`
	SleepEnd   int64    `json:"sleep_end"`
	End        int64    `json:"end"`
	// What the step writes to the run's state, with StepInput.State.
	Writes map[string]any `json:"writes,omitempty"`
	// With an LLM, the text of the reply the step received.
	Reply string `json:"reply,omitempty"`
}

// Workflow runs the 4 steps one after another and returns the trail the
// last step returned, which should be the 4 step names in order.
func Workflow(ctx workflow.Context, run string) ([]string, error) {
	// Activity options as an application would set them: a start-to-close
	// timeout and Temporal's default retry policy. A retried step shows in
	// its history as an attempt above 1, which the scenario reports.
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
	})
	trail := []string{}
	for _, step := range Steps {
		var out StepOutput
		if err := workflow.ExecuteActivity(ctx, step, StepInput{Run: run, Trail: trail}).Get(ctx, &out); err != nil {
			return nil, err
		}
		trail = out.Trail
	}
	return trail, nil
}

// StateWorkflow is Workflow, but its run keeps a state, as the other engines'
// state-writes runs do: each step returns what it writes (Writes), recorded in
// the run's history with the step's completion, and the workflow puts each
// key's new value in the state, replacing the old one. It returns the trail
// and the final state. With an LLM (LLM_URL), step1, step2 and step3 each
// request it instead of sleeping, and step4, with no wait, also saves step2's
// and step3's replies under "replies", as b and c.
func StateWorkflow(ctx workflow.Context, run string) (StateResult, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
	})
	trail := []string{}
	state := map[string]any{}
	replies := map[string]string{}
	for _, step := range Steps {
		in := StepInput{Run: run, Trail: trail, State: true}
		// With an LLM, step4 gets step2's and step3's replies to save.
		if step == "step4" && (replies["step2"] != "" || replies["step3"] != "") {
			in.Replies = map[string]string{"b": replies["step2"], "c": replies["step3"]}
		}
		var out StepOutput
		if err := workflow.ExecuteActivity(ctx, step, in).Get(ctx, &out); err != nil {
			return StateResult{}, err
		}
		replies[step] = out.Reply
		trail = out.Trail
		for k, v := range out.Writes {
			state[k] = v
		}
	}
	return StateResult{Trail: trail, State: state}, nil
}

// The parallel workflow: a → [b, c] → d. Once a has completed, b and c are
// scheduled together, in the same workflow task; d is scheduled once both
// have completed. Each step sleeps 10 ms and writes to the run's state as the
// chain's steps do (a and b as step1 and step2, c and d as step3 and step4),
// so the final state is FinalState. The critical path is 30 ms. With an LLM
// (LLM_URL), a, b and c each request it instead of sleeping, and d, with no
// wait, also saves b's and c's replies under "replies".
const ParallelWorkflowType = "Parallel"

// ParallelSteps are the parallel workflow's activities: a, then b and c at
// once, then d.
var ParallelSteps = []string{"a", "b", "c", "d"}

// ParallelWorkflow runs a, then b and c at once, then d, merging each step's
// writes into the run's state. d receives the state after b and c and checks
// it (Activities.Step), failing the run if either's writes are missing. It
// returns the trail (a, b, c, d) and the final state.
func ParallelWorkflow(ctx workflow.Context, run string) (StateResult, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
	})
	state := map[string]any{}
	merge := func(w map[string]any) {
		for k, v := range w {
			state[k] = v
		}
	}
	var a StepOutput
	if err := workflow.ExecuteActivity(ctx, "a", StepInput{Run: run, Trail: []string{}, State: true}).Get(ctx, &a); err != nil {
		return StateResult{}, err
	}
	merge(a.Writes)
	// The fork: both scheduled before either is waited on.
	fb := workflow.ExecuteActivity(ctx, "b", StepInput{Run: run, Trail: a.Trail, State: true})
	fc := workflow.ExecuteActivity(ctx, "c", StepInput{Run: run, Trail: a.Trail, State: true})
	var b, c StepOutput
	errB := fb.Get(ctx, &b)
	errC := fc.Get(ctx, &c)
	if errB != nil {
		return StateResult{}, errB
	}
	if errC != nil {
		return StateResult{}, errC
	}
	// The join: b's and c's writes touch different keys.
	merge(b.Writes)
	merge(c.Writes)
	var d StepOutput
	joined := []string{"a", "b", "c"}
	in := StepInput{Run: run, Trail: joined, State: true, Current: state}
	if b.Reply != "" || c.Reply != "" {
		in.Replies = map[string]string{"b": b.Reply, "c": c.Reply}
	}
	if err := workflow.ExecuteActivity(ctx, "d", in).Get(ctx, &d); err != nil {
		return StateResult{}, err
	}
	merge(d.Writes)
	return StateResult{Trail: d.Trail, State: state}, nil
}

// checkJoin is d's check of the state it receives: b's list and c's map.
func checkJoin(cur map[string]any) error {
	got, _ := json.Marshal(map[string]any{"list": cur["list"], "map": cur["map"]})
	want, _ := json.Marshal(map[string]any{"list": Writes("b")["list"], "map": Writes("c")["map"]})
	if string(got) != string(want) {
		return temporal.NewNonRetryableApplicationError(
			fmt.Sprintf("d received state %s, want %s", got, want), "WrongJoinState", nil)
	}
	return nil
}

// Execution is one execution of a step as the worker saw it, for the
// scenario's exactly-once check.
type Execution struct {
	Run     string `json:"run"`
	Step    string `json:"step"`
	Attempt int32  `json:"attempt"`
	Start   int64  `json:"start"`
	End     int64  `json:"end"`
}

// Recorder keeps every step execution.
type Recorder interface {
	Record(Execution)
}

// Activities holds the step implementation and where it records executions.
// With LLM set, a step requests it instead of sleeping.
type Activities struct {
	Rec Recorder
	LLM *LLM
}

// Step is every step's body: sleep 10 ms (or, with an LLM, one request to
// it), add the step's name to the trail. SleepStart and SleepEnd time either.
// With an LLM, the last step (d, or step4 in StateWorkflow) neither waits nor
// requests: it saves the replies b and c (step2 and step3) received to the
// run's state.
func (a *Activities) Step(ctx context.Context, in StepInput) (StepOutput, error) {
	start := time.Now()
	info := activity.GetInfo(ctx)
	step := info.ActivityType.Name
	if info.WorkflowExecution.ID != in.Run {
		return StepOutput{}, fmt.Errorf("step %s of %s got run %q", step, info.WorkflowExecution.ID, in.Run)
	}
	if step == "d" {
		if err := checkJoin(in.Current); err != nil {
			return StepOutput{}, err
		}
	}
	var reply string
	var replies map[string]any
	sleepStart := time.Now()
	switch {
	case a.LLM != nil && (step == "d" || step == "step4"):
		if in.Replies["b"] == "" || in.Replies["c"] == "" {
			return StepOutput{}, temporal.NewNonRetryableApplicationError(
				fmt.Sprintf("%s received replies %v, want b's and c's", step, in.Replies), "MissingReplies", nil)
		}
		replies = map[string]any{"b": in.Replies["b"], "c": in.Replies["c"]}
	case a.LLM != nil:
		var err error
		if reply, err = a.LLM.Complete(step); err != nil {
			return StepOutput{}, err
		}
	default:
		time.Sleep(Sleep)
	}
	sleepEnd := time.Now()
	out := StepOutput{
		Run:        in.Run,
		Trail:      append(append([]string{}, in.Trail...), step),
		Start:      start.UnixNano(),
		SleepStart: sleepStart.UnixNano(),
		SleepEnd:   sleepEnd.UnixNano(),
		Reply:      reply,
	}
	if in.State {
		out.Writes = Writes(step)
		if replies != nil {
			out.Writes = map[string]any{"list": out.Writes["list"], "replies": replies}
		}
	}
	out.End = time.Now().UnixNano()
	if a.Rec != nil {
		a.Rec.Record(Execution{Run: in.Run, Step: step, Attempt: info.Attempt, Start: out.Start, End: out.End})
	}
	return out, nil
}
