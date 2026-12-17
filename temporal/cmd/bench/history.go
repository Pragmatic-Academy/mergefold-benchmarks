package main

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"

	"temporalbench/chain"
)

// wtRec is one workflow task as the history records it, times in Unix ns.
type wtRec struct {
	Scheduled, Started, Completed int64
	Outcome                       string // completed, failed, timed_out
}

// actRec is one activity (one step) as the history records it.
type actRec struct {
	Type                          string
	Scheduled, Started, Completed int64
	Attempt                       int32
	Outcome                       string
	ByWT                          int64 // the workflow task completion that scheduled it
	Out                           chain.StepOutput
}

// runRec is one run's history, digested.
type runRec struct {
	ID       string
	Batch    int
	Found    bool
	Status   string
	Started  int64
	Closed   int64
	ClosedBy int64 // the workflow task completion that closed it
	Trail    []string
	State    map[string]any   // the final state, for StateWorkflow's runs
	WTs      map[int64]*wtRec // by scheduled event id
	WTByDone map[int64]*wtRec // by completed event id
	WTOrder  []*wtRec
	Acts     []*actRec
	Events   int
	Problem  string
}

// fetchHistories reads every run's history through the frontend, `fetchers`
// at a time, after the scenario is over.
func fetchHistories(c client.Client, batches, size, fetchers int) []*runRec {
	runs := make([]*runRec, 0, batches*size)
	for b := 0; b < batches; b++ {
		for i := 0; i < size; i++ {
			runs = append(runs, &runRec{ID: fmt.Sprintf("b%d-%d", b, i), Batch: b})
		}
	}
	jobs := make(chan *runRec)
	var wg sync.WaitGroup
	for w := 0; w < fetchers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r := range jobs {
				for attempt := 0; ; attempt++ {
					err := readHistory(c, r)
					if err == nil || attempt == 4 {
						if err != nil {
							r.Problem = "history: " + err.Error()
						}
						break
					}
					time.Sleep(time.Second)
				}
			}
		}()
	}
	for _, r := range runs {
		jobs <- r
	}
	close(jobs)
	wg.Wait()
	return runs
}

func readHistory(c client.Client, r *runRec) error {
	*r = runRec{ID: r.ID, Batch: r.Batch, WTs: map[int64]*wtRec{}, WTByDone: map[int64]*wtRec{}}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	it := c.GetWorkflowHistory(ctx, r.ID, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	acts := map[int64]*actRec{}
	dc := converter.GetDefaultDataConverter()
	for it.HasNext() {
		ev, err := it.Next()
		if err != nil {
			return err
		}
		r.Found = true
		r.Events++
		digestEvent(r, acts, dc, ev)
	}
	return nil
}

func digestEvent(r *runRec, acts map[int64]*actRec, dc converter.DataConverter, ev *historypb.HistoryEvent) {
	t := ev.GetEventTime().AsTime().UnixNano()
	switch ev.GetEventType() {
	case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED:
		r.Started = t
		r.Status = "running"
	case enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED:
		w := &wtRec{Scheduled: t}
		r.WTs[ev.GetEventId()] = w
		r.WTOrder = append(r.WTOrder, w)
	case enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED:
		if w := r.WTs[ev.GetWorkflowTaskStartedEventAttributes().GetScheduledEventId()]; w != nil {
			w.Started = t
		}
	case enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:
		if w := r.WTs[ev.GetWorkflowTaskCompletedEventAttributes().GetScheduledEventId()]; w != nil {
			w.Completed, w.Outcome = t, "completed"
			r.WTByDone[ev.GetEventId()] = w
		}
	case enumspb.EVENT_TYPE_WORKFLOW_TASK_FAILED:
		if w := r.WTs[ev.GetWorkflowTaskFailedEventAttributes().GetScheduledEventId()]; w != nil {
			w.Completed, w.Outcome = t, "failed"
		}
	case enumspb.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT:
		if w := r.WTs[ev.GetWorkflowTaskTimedOutEventAttributes().GetScheduledEventId()]; w != nil {
			w.Completed, w.Outcome = t, "timed_out:"+ev.GetWorkflowTaskTimedOutEventAttributes().GetTimeoutType().String()
		}
	case enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
		a := ev.GetActivityTaskScheduledEventAttributes()
		ar := &actRec{Type: a.GetActivityType().GetName(), Scheduled: t, ByWT: a.GetWorkflowTaskCompletedEventId()}
		acts[ev.GetEventId()] = ar
		r.Acts = append(r.Acts, ar)
	case enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED:
		a := ev.GetActivityTaskStartedEventAttributes()
		if ar := acts[a.GetScheduledEventId()]; ar != nil {
			ar.Started, ar.Attempt = t, a.GetAttempt()
		}
	case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
		a := ev.GetActivityTaskCompletedEventAttributes()
		if ar := acts[a.GetScheduledEventId()]; ar != nil {
			ar.Completed, ar.Outcome = t, "completed"
			if err := dc.FromPayloads(a.GetResult(), &ar.Out); err != nil {
				ar.Outcome = "undecodable result"
			}
		}
	case enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED:
		if ar := acts[ev.GetActivityTaskFailedEventAttributes().GetScheduledEventId()]; ar != nil {
			ar.Completed, ar.Outcome = t, "failed"
		}
	case enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT:
		if ar := acts[ev.GetActivityTaskTimedOutEventAttributes().GetScheduledEventId()]; ar != nil {
			ar.Completed, ar.Outcome = t, "timed_out"
		}
	case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED:
		a := ev.GetWorkflowExecutionCompletedEventAttributes()
		r.Closed, r.Status, r.ClosedBy = t, "completed", a.GetWorkflowTaskCompletedEventId()
		// Workflow returns the trail; StateWorkflow an object with the trail
		// and the state.
		var raw json.RawMessage
		if err := dc.FromPayloads(a.GetResult(), &raw); err != nil {
			r.Problem = "undecodable result"
		} else if len(raw) > 0 && raw[0] == '{' {
			var sr chain.StateResult
			if err := json.Unmarshal(raw, &sr); err != nil {
				r.Problem = "undecodable result"
			}
			r.Trail, r.State = sr.Trail, sr.State
		} else if err := json.Unmarshal(raw, &r.Trail); err != nil {
			r.Problem = "undecodable result"
		}
	case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED:
		r.Closed, r.Status = t, "failed"
		// The failure, such as the parallel workflow's d finding b's or c's
		// writes missing from the state it received.
		f := ev.GetWorkflowExecutionFailedEventAttributes().GetFailure()
		for f.GetCause() != nil {
			f = f.GetCause()
		}
		r.Problem = f.GetMessage()
	case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TIMED_OUT:
		r.Closed, r.Status = t, "timed_out"
	case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED:
		r.Closed, r.Status = t, "terminated"
	case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED:
		r.Closed, r.Status = t, "canceled"
	}
}
