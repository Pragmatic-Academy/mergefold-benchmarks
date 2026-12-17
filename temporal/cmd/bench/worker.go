package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/types/known/durationpb"

	"temporalbench/chain"
)

// workerMain runs the benchmark's SDK worker: one process, polling the
// chain4 task queue for workflow and activity tasks. Its activity slots are
// the benchmark's concurrency: 50 steps running at once in all.
func workerMain(args []string) error {
	fs := flag.NewFlagSet("worker", flag.ExitOnError)
	frontend := fs.String("frontend", "127.0.0.1:7233", "the Temporal frontend")
	namespace := fs.String("namespace", "bench", "namespace to register and poll")
	activitySlots := fs.Int("activity-slots", envInt("ACTIVITY_SLOTS", 50), "activity slots: steps running at once")
	workflowSlots := fs.Int("workflow-slots", envInt("WORKFLOW_SLOTS", 1000), "workflow task slots (the SDK's default is 1000)")
	pollers := fs.String("pollers", envStr("POLLERS", "autoscaling"), `"autoscaling" or a fixed number of pollers per task type`)
	eager := fs.Bool("eager", envStr("EAGER_ACTIVITIES", "true") == "true", "request eager activity dispatch (the SDK's default)")
	stickyCache := fs.Int("sticky-cache", envInt("STICKY_CACHE", 10000), "sticky workflow cache size (the SDK's default is 10000)")
	listen := fs.String("listen", ":9099", "where to serve /healthz and /dump")
	_ = fs.Parse(args)

	logger := log.NewStructuredLogger(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})))

	rec := &recorder{}
	act := newSlotStats("activity", mustFixed(*activitySlots))
	wft := newSlotStats("workflow", mustFixed(*workflowSlots))
	var ready atomic.Bool

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready.Load() {
			http.Error(w, "starting", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("/dump", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("content-type", "application/json")
		_ = json.NewEncoder(w).Encode(workerDump{
			Options: map[string]any{
				"activity_slots": *activitySlots, "workflow_slots": *workflowSlots,
				"pollers": *pollers, "eager_activities": *eager, "sticky_cache": *stickyCache,
			},
			Activity:   act.snapshot(),
			Workflow:   wft.snapshot(),
			Executions: rec.all(),
		})
	})
	go func() {
		if err := http.ListenAndServe(*listen, mux); err != nil {
			fmt.Fprintln(os.Stderr, "http:", err)
			os.Exit(1)
		}
	}()

	if err := registerNamespace(*frontend, *namespace, logger); err != nil {
		return err
	}

	c, err := client.Dial(client.Options{HostPort: *frontend, Namespace: *namespace, Logger: logger})
	if err != nil {
		return err
	}
	defer c.Close()

	fixed := func(n int) worker.SlotSupplier { return mustFixed(n) }
	tuner, err := worker.NewCompositeTuner(worker.CompositeTunerOptions{
		WorkflowSlotSupplier:      wft,
		ActivitySlotSupplier:      act,
		LocalActivitySlotSupplier: fixed(1000),
		NexusSlotSupplier:         fixed(1000),
	})
	if err != nil {
		return err
	}
	opts := worker.Options{Tuner: tuner, DisableEagerActivities: !*eager}
	if *pollers == "autoscaling" {
		opts.WorkflowTaskPollerBehavior = worker.NewPollerBehaviorAutoscaling(worker.PollerBehaviorAutoscalingOptions{})
		opts.ActivityTaskPollerBehavior = worker.NewPollerBehaviorAutoscaling(worker.PollerBehaviorAutoscalingOptions{})
	} else {
		n, err := strconv.Atoi(*pollers)
		if err != nil {
			return fmt.Errorf("pollers: %w", err)
		}
		opts.MaxConcurrentWorkflowTaskPollers = n
		opts.MaxConcurrentActivityTaskPollers = n
	}
	worker.SetStickyWorkflowCacheSize(*stickyCache)

	w := worker.New(c, chain.TaskQueue, opts)
	w.RegisterWorkflowWithOptions(chain.Workflow, workflow.RegisterOptions{Name: chain.WorkflowType})
	w.RegisterWorkflowWithOptions(chain.StateWorkflow, workflow.RegisterOptions{Name: chain.StateWorkflowType})
	w.RegisterWorkflowWithOptions(chain.ParallelWorkflow, workflow.RegisterOptions{Name: chain.ParallelWorkflowType})
	acts := &chain.Activities{Rec: rec}
	if url := os.Getenv("LLM_URL"); url != "" {
		acts.LLM = chain.NewLLM(url)
		fmt.Println("[bench] steps request", url, "instead of sleeping")
	}
	for _, step := range append(append([]string{}, chain.Steps...), chain.ParallelSteps...) {
		w.RegisterActivityWithOptions(acts.Step, activity.RegisterOptions{Name: step})
	}
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()

	go act.sample(100 * time.Millisecond)
	go wft.sample(100 * time.Millisecond)
	ready.Store(true)
	fmt.Fprintf(os.Stderr, "[bench worker] polling %s on %s: %d activity slots, %d workflow slots, pollers %s, eager %v, sticky cache %d\n",
		chain.TaskQueue, *frontend, *activitySlots, *workflowSlots, *pollers, *eager, *stickyCache)
	<-worker.InterruptCh()
	return nil
}

// registerNamespace registers the namespace once the frontend answers, then
// waits out two of the servers' namespace cache refreshes (2 s each), so
// every service knows it before any workflow starts.
func registerNamespace(frontend, namespace string, logger log.Logger) error {
	deadline := time.Now().Add(10 * time.Minute)
	for {
		err := func() error {
			nc, err := client.NewNamespaceClient(client.Options{HostPort: frontend, Logger: logger})
			if err != nil {
				return err
			}
			defer nc.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			err = nc.Register(ctx, &workflowservice.RegisterNamespaceRequest{
				Namespace:                        namespace,
				WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour),
			})
			var exists *serviceerror.NamespaceAlreadyExists
			if err != nil && !errors.As(err, &exists) {
				return err
			}
			_, err = nc.Describe(ctx, namespace)
			return err
		}()
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("registering namespace %s: %w", namespace, err)
		}
		time.Sleep(time.Second)
	}
	time.Sleep(5 * time.Second)
	return nil
}

func mustFixed(n int) worker.SlotSupplier {
	s, err := worker.NewFixedSizeSlotSupplier(n)
	if err != nil {
		panic(err)
	}
	return s
}

// recorder keeps every step execution the worker ran.
type recorder struct {
	mu   sync.Mutex
	list []chain.Execution
}

func (r *recorder) Record(e chain.Execution) {
	r.mu.Lock()
	r.list = append(r.list, e)
	r.mu.Unlock()
}

func (r *recorder) all() []chain.Execution {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]chain.Execution(nil), r.list...)
}

// slotStats wraps a fixed-size slot supplier and records how its slots are
// used. The SDK reserves a slot before it polls, marks it used once a task
// arrives, and releases it once the task is processed (for an activity: after
// RespondActivityTaskCompleted returns). So a slot is held, here, from
// MarkSlotUsed to ReleaseSlot. A freed slot's wait is from a release to the
// next MarkSlotUsed, pairing releases and uses first in, first out.
type slotStats struct {
	name  string
	inner worker.SlotSupplier

	mu         sync.Mutex
	inUse      int
	issued     int
	lastChange int64
	busyNs     float64 // slot-nanoseconds spent in use
	firstUse   int64
	used       int64
	eagerTried int64
	eagerGot   int64
	eagerUsed  int64
	unused     int64
	heldUs     []int32
	gapUs      []int32
	freed      []int64
	freedHead  int
	samples    [][3]int64 // unix ms, slots in use, slots issued (in use or polling)
}

type permitInfo struct {
	eager  bool
	usedAt int64
}

func newSlotStats(name string, inner worker.SlotSupplier) *slotStats {
	return &slotStats{name: name, inner: inner}
}

func (s *slotStats) ReserveSlot(ctx context.Context, info worker.SlotReservationInfo) (*worker.SlotPermit, error) {
	p, err := s.inner.ReserveSlot(ctx, info)
	if p != nil {
		p.UserData = &permitInfo{}
		s.mu.Lock()
		s.issued++
		s.mu.Unlock()
	}
	return p, err
}

func (s *slotStats) TryReserveSlot(info worker.SlotReservationInfo) *worker.SlotPermit {
	p := s.inner.TryReserveSlot(info)
	s.mu.Lock()
	s.eagerTried++
	if p != nil {
		s.eagerGot++
		s.issued++
	}
	s.mu.Unlock()
	if p != nil {
		p.UserData = &permitInfo{eager: true}
	}
	return p
}

func (s *slotStats) advance(now int64) {
	if s.lastChange != 0 {
		s.busyNs += float64(s.inUse) * float64(now-s.lastChange)
	}
	s.lastChange = now
}

func (s *slotStats) MarkSlotUsed(info worker.SlotMarkUsedInfo) {
	now := time.Now().UnixNano()
	pi, _ := info.Permit().UserData.(*permitInfo)
	if pi != nil {
		pi.usedAt = now
	}
	s.inner.MarkSlotUsed(info)
	s.mu.Lock()
	s.advance(now)
	s.inUse++
	s.used++
	if s.firstUse == 0 {
		s.firstUse = now
	}
	if pi != nil && pi.eager {
		s.eagerUsed++
	}
	if s.freedHead < len(s.freed) {
		s.gapUs = append(s.gapUs, int32((now-s.freed[s.freedHead])/1000))
		s.freedHead++
	}
	s.mu.Unlock()
}

func (s *slotStats) ReleaseSlot(info worker.SlotReleaseInfo) {
	now := time.Now().UnixNano()
	pi, _ := info.Permit().UserData.(*permitInfo)
	s.inner.ReleaseSlot(info)
	s.mu.Lock()
	s.issued--
	if pi != nil && pi.usedAt != 0 {
		s.advance(now)
		s.inUse--
		s.heldUs = append(s.heldUs, int32((now-pi.usedAt)/1000))
		s.freed = append(s.freed, now)
	} else {
		s.unused++
	}
	s.mu.Unlock()
}

func (s *slotStats) MaxSlots() int { return s.inner.MaxSlots() }

func (s *slotStats) sample(every time.Duration) {
	for range time.Tick(every) {
		s.mu.Lock()
		s.samples = append(s.samples, [3]int64{time.Now().UnixMilli(), int64(s.inUse), int64(s.issued)})
		s.mu.Unlock()
	}
}

type slotSnapshot struct {
	Name       string     `json:"name"`
	Slots      int        `json:"slots"`
	Used       int64      `json:"used"`
	EagerTried int64      `json:"eager_tried"`
	EagerGot   int64      `json:"eager_reserved"`
	EagerUsed  int64      `json:"eager_used"`
	Unused     int64      `json:"reserved_unused"`
	BusyMs     float64    `json:"busy_slot_ms"`
	FirstUseMs int64      `json:"first_use_ms"`
	HeldUs     []int32    `json:"held_us"`
	GapUs      []int32    `json:"gap_us"`
	Samples    [][3]int64 `json:"samples"`
}

func (s *slotStats) snapshot() slotSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.advance(time.Now().UnixNano())
	return slotSnapshot{
		Name: s.name, Slots: s.inner.MaxSlots(), Used: s.used,
		EagerTried: s.eagerTried, EagerGot: s.eagerGot, EagerUsed: s.eagerUsed, Unused: s.unused,
		BusyMs: s.busyNs / 1e6, FirstUseMs: s.firstUse / 1e6,
		HeldUs: append([]int32(nil), s.heldUs...), GapUs: append([]int32(nil), s.gapUs...),
		Samples: append([][3]int64(nil), s.samples...),
	}
}

type workerDump struct {
	Options    map[string]any    `json:"options"`
	Activity   slotSnapshot      `json:"activity"`
	Workflow   slotSnapshot      `json:"workflow"`
	Executions []chain.Execution `json:"executions"`
}

func envInt(k string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return v
	}
	return def
}

func envStr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
