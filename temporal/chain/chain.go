// Package chain is the benchmark's workflow: step1 → step2 → step3 → step4,
// each step an activity of its own that sleeps 10 ms (standing in for an API
// call) and does nothing else. The workflow schedules each step once the one
// before it has completed, so every step is a task the server schedules,
// dispatches through matching and records in the run's history.
package chain

import (
	"context"
	"fmt"
	"time"

	"go.temporal.io/sdk/activity"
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
}

// Writes is what each step writes to its run's state in the state-writes
// benchmark, the same in every engine (see langgraph/bench.py): step1 a map and step2 a list, which step3 and
// step4 overwrite, each replacing the key's whole value.
func Writes(step string) map[string]any {
	switch step {
	case "step1":
		return map[string]any{"map": map[string]any{"a": 1, "b": 2, "c": 3}}
	case "step2":
		return map[string]any{"list": []any{1, 2, 3}}
	case "step3":
		return map[string]any{"map": map[string]any{"a": 10, "b": 20, "c": 30}}
	case "step4":
		return map[string]any{"list": []any{10, 20, 30}}
	}
	return nil
}

// FinalState is a run's state once every step has written: step3's map and
// step4's list.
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
// and the final state.
func StateWorkflow(ctx workflow.Context, run string) (StateResult, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
	})
	trail := []string{}
	state := map[string]any{}
	for _, step := range Steps {
		var out StepOutput
		if err := workflow.ExecuteActivity(ctx, step, StepInput{Run: run, Trail: trail, State: true}).Get(ctx, &out); err != nil {
			return StateResult{}, err
		}
		trail = out.Trail
		for k, v := range out.Writes {
			state[k] = v
		}
	}
	return StateResult{Trail: trail, State: state}, nil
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
type Activities struct {
	Rec Recorder
}

// Step is every step's body: sleep 10 ms, add the step's name to the trail.
func (a *Activities) Step(ctx context.Context, in StepInput) (StepOutput, error) {
	start := time.Now()
	info := activity.GetInfo(ctx)
	step := info.ActivityType.Name
	if info.WorkflowExecution.ID != in.Run {
		return StepOutput{}, fmt.Errorf("step %s of %s got run %q", step, info.WorkflowExecution.ID, in.Run)
	}
	sleepStart := time.Now()
	time.Sleep(Sleep)
	sleepEnd := time.Now()
	out := StepOutput{
		Run:        in.Run,
		Trail:      append(append([]string{}, in.Trail...), step),
		Start:      start.UnixNano(),
		SleepStart: sleepStart.UnixNano(),
		SleepEnd:   sleepEnd.UnixNano(),
	}
	if in.State {
		out.Writes = Writes(step)
	}
	out.End = time.Now().UnixNano()
	if a.Rec != nil {
		a.Rec.Record(Execution{Run: in.Run, Step: step, Attempt: info.Attempt, Start: out.Start, End: out.End})
	}
	return out, nil
}
