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
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/log"

	"temporalbench/chain"
)

// One benchmark scenario, run in the tools container (run.sh starts it):
//
//  1. checkpoints, resets pg_stat_statements and snapshots Postgres's
//     counters and the Temporal services' Prometheus metrics;
//  2. starts the samplers: pg_stat_activity every 100 ms, every container's
//     cgroup CPU counters every second;
//  3. starts --batches batches of --batch-size runs, --interval seconds apart
//     (start to start), each batch by --submitters concurrent
//     StartWorkflowExecution calls through the Go SDK client;
//  4. waits until every run is closed (Temporal's current_executions table);
//  5. reads every run's history back, and the worker's records of its slots
//     and step executions, works out latencies, hops, per-step times and the
//     correctness checks, and writes them all to --out as JSON.
type scenarioOpts struct {
	Label      string `json:"label"`
	Out        string `json:"out"`
	Batches    int    `json:"batches"`
	BatchSize  int    `json:"batch_size"`
	Interval   int    `json:"interval_s"`
	Submitters int    `json:"submitters"`
	Frontend   string `json:"frontend"`
	Namespace  string `json:"namespace"`
	WorkerURL  string `json:"worker_url"`
	Metrics    string `json:"metrics"`
	Fetchers   int    `json:"fetchers"`
	Workflow   string `json:"workflow"`
	Analyze    bool   `json:"analyze"`
}

func scenarioMain(args []string) error {
	var o scenarioOpts
	fs := flag.NewFlagSet("scenario", flag.ExitOnError)
	fs.StringVar(&o.Label, "label", "", "label for the result")
	fs.StringVar(&o.Out, "out", "", "result file (JSON)")
	fs.IntVar(&o.Batches, "batches", 3, "batches")
	fs.IntVar(&o.BatchSize, "batch-size", 10000, "runs per batch")
	fs.IntVar(&o.Interval, "interval", 5, "seconds between batch starts")
	fs.IntVar(&o.Submitters, "submitters", 256, "concurrent StartWorkflowExecution calls per batch")
	fs.StringVar(&o.Frontend, "frontend", "engine:7233", "Temporal frontend")
	fs.StringVar(&o.Namespace, "namespace", "bench", "namespace")
	fs.StringVar(&o.WorkerURL, "worker-url", "http://engine:9099", "the benchmark worker's HTTP address")
	fs.StringVar(&o.Metrics, "metrics", "frontend=engine:9090,history=engine:9091,matching=engine:9092,worker=engine:9093", "Prometheus endpoints of the server's processes")
	fs.IntVar(&o.Fetchers, "fetchers", 64, "concurrent history reads after the run")
	fs.StringVar(&o.Workflow, "workflow", chain.WorkflowType, "workflow type to start: "+chain.WorkflowType+", or "+chain.StateWorkflowType+" to keep and check a state")
	fs.BoolVar(&o.Analyze, "analyze", false, "VACUUM ANALYZE both Temporal databases before the load, as the other engines' rounds do")
	_ = fs.Parse(args)
	if o.Out == "" {
		return errors.New("--out is required")
	}
	ctx := context.Background()
	total := o.Batches * o.BatchSize

	// Control connections: one to the `postgres` database for the statistics
	// views (cluster-wide), one to `temporal` for counting closed runs. Their
	// statements carry a /*bench*/ prefix, which the statement report drops.
	pgCtl, err := pgx.Connect(ctx, pgURL("postgres", "bench-control"))
	if err != nil {
		return err
	}
	defer pgCtl.Close(ctx)
	pgTemporal, err := pgx.Connect(ctx, pgURL("temporal", "bench-control"))
	if err != nil {
		return err
	}
	defer pgTemporal.Close(ctx)

	quiet := log.NewStructuredLogger(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn})))
	c, err := client.Dial(client.Options{HostPort: o.Frontend, Namespace: o.Namespace, Logger: quiet})
	if err != nil {
		return err
	}
	defer c.Close()
	ns, err := c.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: o.Namespace})
	if err != nil {
		return err
	}
	nsID := strings.ReplaceAll(ns.GetNamespaceInfo().GetId(), "-", "")
	sys, err := c.WorkflowService().GetSystemInfo(ctx, &workflowservice.GetSystemInfoRequest{})
	if err != nil {
		return err
	}

	var already int
	if err := pgTemporal.QueryRow(ctx, `/*bench*/ select count(*) from current_executions where namespace_id = decode($1, 'hex')`, nsID).Scan(&already); err != nil {
		return err
	}
	if already > 0 {
		return fmt.Errorf("namespace %s already has %d runs: start from an empty database", o.Namespace, already)
	}
	logf("server %s; runs to start: %d", sys.GetServerVersion(), total)

	if o.Analyze {
		for _, db := range []string{"temporal", "temporal_visibility"} {
			conn, err := pgx.Connect(ctx, pgURL(db, "bench-control"))
			if err != nil {
				return err
			}
			_, err = conn.Exec(ctx, `/*bench*/ vacuum analyze`)
			conn.Close(ctx)
			if err != nil {
				return err
			}
		}
		logf("vacuum analyze done")
	}
	if _, err := pgCtl.Exec(ctx, `/*bench*/ checkpoint`); err != nil {
		return err
	}
	if _, err := pgCtl.Exec(ctx, `/*bench*/ select pg_stat_statements_reset()`); err != nil {
		return err
	}
	dbBefore, err := dbCounters(ctx, pgCtl)
	if err != nil {
		return err
	}
	walBefore, err := walCounters(ctx, pgCtl)
	if err != nil {
		return err
	}
	endpoints := parseEndpoints(o.Metrics)
	metricsBefore := scrapeAll(endpoints)

	ids := cgroupIDs()
	smp, err := startSamplers(ctx, ids)
	if err != nil {
		return err
	}
	cpuStart := cpuSnapshot(ids)

	// ------------------------------------------------------------ load
	origin := time.Now().Add(200 * time.Millisecond)
	batches := make([]batchResult, o.Batches)
	var wg sync.WaitGroup
	for b := 0; b < o.Batches; b++ {
		at := origin.Add(time.Duration(b*o.Interval) * time.Second)
		time.Sleep(time.Until(at))
		logf("batch %d: starting %d runs", b, o.BatchSize)
		wg.Add(1)
		go func(b int) {
			defer wg.Done()
			batches[b] = fireBatch(c, b, o.BatchSize, o.Submitters, origin, o.Workflow)
			logf("batch %d: submitted in %d ms, %d failed", b, batches[b].SubmittedMs, batches[b].Failed)
		}(b)
	}
	wg.Wait()

	// ------------------------------------------------------------ wait
	var closed, created int
	last, lastChange := -1, time.Now()
	for {
		err := pgTemporal.QueryRow(ctx, `/*bench*/ select count(*) filter (where status <> 1), count(*)
			from current_executions where namespace_id = decode($1, 'hex')`, nsID).Scan(&closed, &created)
		if err != nil {
			return err
		}
		if closed != last {
			last, lastChange = closed, time.Now()
		}
		if closed >= total && created >= total {
			break
		}
		if time.Since(lastChange) > 120*time.Second {
			logf("no progress for 120 s: %d closed of %d created", closed, created)
			break
		}
		time.Sleep(250 * time.Millisecond)
	}
	cpuEnd := cpuSnapshot(ids)
	samples := smp.stop()
	logf("all closed: %d of %d", closed, created)

	dbAfter, err := dbCounters(ctx, pgCtl)
	if err != nil {
		return err
	}
	walAfter, err := walCounters(ctx, pgCtl)
	if err != nil {
		return err
	}
	statements, err := topStatements(ctx, pgCtl)
	if err != nil {
		return err
	}
	metricsAfter := scrapeAll(endpoints)

	logf("reading the worker's records")
	dump, err := fetchDump(o.WorkerURL)
	if err != nil {
		return err
	}
	logf("reading %d histories", total)
	t0 := time.Now()
	runs := fetchHistories(c, o.Batches, o.BatchSize, o.Fetchers)
	logf("read in %.1f s", time.Since(t0).Seconds())

	res := analyse(analysisInput{
		opts: o, batches: batches, runs: runs, dump: dump, samples: samples,
		cpuStart: cpuStart, cpuEnd: cpuEnd, ids: ids,
		dbBefore: dbBefore, dbAfter: dbAfter, walBefore: walBefore, walAfter: walAfter,
		statements: statements, metricsBefore: metricsBefore, metricsAfter: metricsAfter,
	})
	res.Summary.Env = map[string]any{
		"server_version":     sys.GetServerVersion(),
		"num_history_shards": os.Getenv("NUM_HISTORY_SHARDS"),
		"dynamic_config":     os.Getenv("DYNAMIC_CONFIG"),
		"history_cache":      os.Getenv("HISTORY_CACHE_MAX_SIZE"),
		"history_memlimit":   os.Getenv("MEM_HISTORY"),
		"worker":             dump.Options,
	}
	scrubNaN(reflect.ValueOf(&res))
	f, err := os.Create(o.Out)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(f)
	enc.SetIndent("", " ")
	if err := enc.Encode(res); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	logf("wrote %s", o.Out)
	brief, _ := json.MarshalIndent(map[string]any{
		"runs_ok": res.Summary.RunsOK, "problems": res.Summary.Problems, "seconds": res.Summary.Seconds,
		"runs_per_s": res.Summary.RunsPerS, "steps_per_s": res.Summary.StepsPerS, "latency_ms": res.Summary.LatencyMs,
	}, "", " ")
	fmt.Println(string(brief))
	return nil
}

type batchResult struct {
	Batch       int            `json:"batch"`
	Start       int64          `json:"start_unix_ns"`
	StartOffMs  float64        `json:"start_offset_ms"`
	SubmittedMs int64          `json:"submitted_ms"`
	Failed      int64          `json:"failed"`
	Errors      []string       `json:"errors"`
	ResponseMs  map[string]any `json:"response_ms"`
}

// fireBatch starts size runs, b<batch>-<i>, with `submitters` goroutines each
// calling StartWorkflowExecution in turn: as fast as the frontend accepts
// them. Each call returns once the run is created and its first workflow task
// scheduled.
func fireBatch(c client.Client, b, size, submitters int, origin time.Time, wfType string) batchResult {
	start := time.Now()
	jobs := make(chan int, size)
	for i := 0; i < size; i++ {
		jobs <- i
	}
	close(jobs)
	resp := make([]float64, size)
	var failed atomic.Int64
	var errMu sync.Mutex
	errs := map[string]int{}
	var wg sync.WaitGroup
	for w := 0; w < submitters; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				id := fmt.Sprintf("b%d-%d", b, i)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				_, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: chain.TaskQueue}, wfType, id)
				cancel()
				resp[i] = float64(time.Since(start).Microseconds()) / 1000
				if err != nil {
					failed.Add(1)
					kind := fmt.Sprintf("%T", err)
					var st serviceerror.ServiceError
					if errors.As(err, &st) {
						kind = st.Status().Code().String()
					}
					errMu.Lock()
					errs[kind]++
					errMu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	done := time.Now()
	sort.Float64s(resp)
	var errList []string
	for k, n := range errs {
		errList = append(errList, fmt.Sprintf("%s ×%d", k, n))
	}
	return batchResult{
		Batch: b, Start: start.UnixNano(), StartOffMs: float64(start.Sub(origin).Microseconds()) / 1000,
		SubmittedMs: done.Sub(start).Milliseconds(), Failed: failed.Load(), Errors: errList,
		ResponseMs: map[string]any{"p50": pct(resp, 50), "p99": pct(resp, 99), "max": resp[len(resp)-1]},
	}
}

func fetchDump(url string) (*workerDump, error) {
	resp, err := http.Get(url + "/dump")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var d workerDump
	if err := json.NewDecoder(resp.Body).Decode(&d); err != nil {
		return nil, err
	}
	return &d, nil
}

func pgURL(db, app string) string {
	host := envStr("PGHOST", "postgres")
	user := envStr("PGUSER", "postgres")
	pw := envStr("PGPASSWORD", "postgres")
	return fmt.Sprintf("postgres://%s:%s@%s:5432/%s?application_name=%s", user, pw, host, db, app)
}

func logf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "[%s] %s\n", time.Now().UTC().Format("15:04:05.000"), fmt.Sprintf(format, args...))
}
