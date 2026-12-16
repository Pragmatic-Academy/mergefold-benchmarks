package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

// ---------------------------------------------------------------- cgroups

// cgroupIDs are the containers whose CPU is read: CG_<name> variables (run.sh
// sets them to container ids), plus this container's own, as "loadgen".
func cgroupIDs() map[string]string {
	ids := map[string]string{}
	for _, kv := range os.Environ() {
		k, v, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(k, "CG_") && v != "" {
			ids[strings.TrimPrefix(k, "CG_")] = v
		}
	}
	if b, err := os.ReadFile("/proc/self/cgroup"); err == nil {
		if m := regexp.MustCompile(`docker/([0-9a-f]{64})`).FindSubmatch(b); m != nil {
			ids["loadgen"] = string(m[1])
		}
	}
	return ids
}

func readKV(path string) map[string]float64 {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	out := map[string]float64{}
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		f := strings.Fields(line)
		if len(f) == 2 {
			v, _ := strconv.ParseFloat(f[1], 64)
			out[f[0]] = v
		}
	}
	return out
}

func cgroupFile(id, name string) string { return fmt.Sprintf("/hostcg/docker/%s/%s", id, name) }

type cpuSnap struct {
	T    int64                         `json:"t"`
	Stat map[string]map[string]float64 `json:"stat"`
	// Each container's memory in bytes: cgroup memory.current, and
	// memory.stat's anon, file and shmem.
	Mem map[string]map[string]float64 `json:"mem,omitempty"`
}

func cpuSnapshot(ids map[string]string) cpuSnap {
	s := cpuSnap{T: time.Now().UnixMilli(), Stat: map[string]map[string]float64{}, Mem: map[string]map[string]float64{}}
	for name, id := range ids {
		if kv := readKV(cgroupFile(id, "cpu.stat")); kv != nil {
			s.Stat[name] = kv
		}
		m := map[string]float64{}
		if b, err := os.ReadFile(cgroupFile(id, "memory.current")); err == nil {
			m["current"], _ = strconv.ParseFloat(strings.TrimSpace(string(b)), 64)
		}
		if kv := readKV(cgroupFile(id, "memory.stat")); kv != nil {
			m["anon"], m["file"], m["shmem"] = kv["anon"], kv["file"], kv["shmem"]
		}
		if len(m) > 0 {
			s.Mem[name] = m
		}
	}
	return s
}

// ---------------------------------------------------------------- samplers

type activitySample struct {
	T     int64          `json:"t"`
	Waits map[string]int `json:"waits"`
	// Backends holding an open transaction while waiting for the client.
	IdleInTx int `json:"idle_in_tx"`
	// Client connections to the temporal databases, busy or not.
	Conns int `json:"conns"`
}

type samples struct {
	Activity []activitySample `json:"activity"`
	CPU      []cpuSnap        `json:"cpu"`
}

type samplerHandle struct {
	stopCh chan struct{}
	wg     sync.WaitGroup
	s      samples
	conn   *pgx.Conn
}

// startSamplers samples pg_stat_activity every 100 ms (from the `postgres`
// database, so its own transactions don't count in the temporal databases'
// commits) and every container's cgroup CPU counters every second.
func startSamplers(ctx context.Context, ids map[string]string) (*samplerHandle, error) {
	conn, err := pgx.Connect(ctx, pgURL("postgres", "bench-sampler"))
	if err != nil {
		return nil, err
	}
	h := &samplerHandle{stopCh: make(chan struct{}), conn: conn}
	h.wg.Add(2)
	go func() {
		defer h.wg.Done()
		for {
			t := time.Now()
			rows, err := conn.Query(ctx, `/*bench*/ select
				  case when state = 'active' then coalesce(wait_event_type || ':' || wait_event, 'CPU') else '' end as w,
				  state = 'idle in transaction' as idle_tx
				from pg_stat_activity
				where backend_type = 'client backend' and pid <> pg_backend_pid()
				  and datname in ('temporal', 'temporal_visibility')
				  and application_name not like 'bench-%'`)
			if err == nil {
				s := activitySample{T: t.UnixMilli(), Waits: map[string]int{}}
				for rows.Next() {
					var w string
					var idleTx bool
					if rows.Scan(&w, &idleTx) == nil {
						s.Conns++
						if w != "" {
							s.Waits[w]++
						}
						if idleTx {
							s.IdleInTx++
						}
					}
				}
				rows.Close()
				h.s.Activity = append(h.s.Activity, s)
			}
			select {
			case <-h.stopCh:
				return
			case <-time.After(100*time.Millisecond - time.Since(t)):
			}
		}
	}()
	go func() {
		defer h.wg.Done()
		for {
			h.s.CPU = append(h.s.CPU, cpuSnapshot(ids))
			select {
			case <-h.stopCh:
				return
			case <-time.After(time.Second):
			}
		}
	}()
	return h, nil
}

func (h *samplerHandle) stop() samples {
	close(h.stopCh)
	h.wg.Wait()
	h.conn.Close(context.Background())
	return h.s
}

// ---------------------------------------------------------------- engine processes

type procSample struct {
	ticks, rssPages float64
}

// engineProcesses splits the engine container's CPU by process, from the
// per-second samples engine/start.sh writes to /procstat/cpu.log: cores used
// by each role between fromMs and toMs, and its largest resident memory.
func engineProcesses(fromMs, toMs int64) map[string]map[string]float64 {
	f, err := os.Open("/procstat/cpu.log")
	if err != nil {
		return nil
	}
	defer f.Close()
	snaps := map[int64]map[string]procSample{}
	maxRSS := map[string]float64{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		p := strings.Fields(sc.Text())
		if len(p) != 4 {
			continue
		}
		ts, _ := strconv.ParseInt(p[0], 10, 64)
		ticks, _ := strconv.ParseFloat(p[2], 64)
		rss, _ := strconv.ParseFloat(p[3], 64)
		if snaps[ts] == nil {
			snaps[ts] = map[string]procSample{}
		}
		snaps[ts][p[1]] = procSample{ticks, rss}
		if ts*1000 >= fromMs && ts*1000 <= toMs+1000 && rss > maxRSS[p[1]] {
			maxRSS[p[1]] = rss
		}
	}
	var t0, t1 int64 = -1, -1
	for ts := range snaps {
		if ts >= fromMs/1000 && (t0 < 0 || ts < t0) {
			t0 = ts
		}
		if ts <= (toMs+999)/1000 && ts > t1 {
			t1 = ts
		}
	}
	if t0 < 0 || t1 <= t0 {
		return nil
	}
	out := map[string]map[string]float64{}
	for role, b := range snaps[t1] {
		a := snaps[t0][role]
		out[role] = map[string]float64{
			"cores":      r2((b.ticks - a.ticks) / 100 / float64(t1-t0)),
			"rss_max_mb": r1(maxRSS[role] * 4096 / 1048576),
			"window_s":   float64(t1 - t0),
		}
	}
	return out
}

// ---------------------------------------------------------------- Postgres

type dbCount map[string]float64

// dbCounters sums pg_stat_database's counters over the two temporal databases.
func dbCounters(ctx context.Context, c *pgx.Conn) (dbCount, error) {
	var commits, rollbacks, ins, upd, del, fetched, read, hit float64
	err := c.QueryRow(ctx, `/*bench*/ select sum(xact_commit), sum(xact_rollback), sum(tup_inserted), sum(tup_updated),
		  sum(tup_deleted), sum(tup_fetched), sum(blks_read), sum(blks_hit)
		from pg_stat_database where datname in ('temporal', 'temporal_visibility')`).
		Scan(&commits, &rollbacks, &ins, &upd, &del, &fetched, &read, &hit)
	return dbCount{"xact_commit": commits, "xact_rollback": rollbacks, "tup_inserted": ins, "tup_updated": upd,
		"tup_deleted": del, "tup_fetched": fetched, "blks_read": read, "blks_hit": hit}, err
}

func walCounters(ctx context.Context, c *pgx.Conn) (dbCount, error) {
	var bytes, records, fpi float64
	err := c.QueryRow(ctx, `/*bench*/ select wal_bytes, wal_records, wal_fpi from pg_stat_wal`).Scan(&bytes, &records, &fpi)
	return dbCount{"wal_bytes": bytes, "wal_records": records, "wal_fpi": fpi}, err
}

type statement struct {
	DB      string  `json:"db"`
	Query   string  `json:"query"`
	Calls   float64 `json:"calls"`
	TotalMs float64 `json:"total_ms"`
	MeanMs  float64 `json:"mean_ms"`
	Rows    float64 `json:"rows"`
}

func topStatements(ctx context.Context, c *pgx.Conn) ([]statement, error) {
	rows, err := c.Query(ctx, `/*bench*/ select d.datname, regexp_replace(s.query, '\s+', ' ', 'g'),
		  s.calls::float8, s.total_exec_time, s.mean_exec_time, s.rows::float8
		from pg_stat_statements s join pg_database d on d.oid = s.dbid
		where d.datname in ('temporal', 'temporal_visibility') and s.query not like '/*bench*/%'
		order by s.total_exec_time desc`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []statement
	for rows.Next() {
		var s statement
		if err := rows.Scan(&s.DB, &s.Query, &s.Calls, &s.TotalMs, &s.MeanMs, &s.Rows); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// ---------------------------------------------------------------- Prometheus

func parseEndpoints(s string) map[string]string {
	out := map[string]string{}
	for _, kv := range strings.Split(s, ",") {
		if k, v, ok := strings.Cut(kv, "="); ok {
			out[k] = v
		}
	}
	return out
}

// scrapeAll reads every server process's Prometheus metrics: each series'
// value by "<service>|<name>{labels}". Histogram buckets are dropped.
func scrapeAll(endpoints map[string]string) map[string]float64 {
	out := map[string]float64{}
	for svc, addr := range endpoints {
		resp, err := http.Get("http://" + addr + "/metrics")
		if err != nil {
			logf("metrics %s: %v", svc, err)
			continue
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		for _, line := range strings.Split(string(body), "\n") {
			if line == "" || line[0] == '#' {
				continue
			}
			i := strings.LastIndexByte(line, ' ')
			if i < 0 {
				continue
			}
			series := line[:i]
			name := series
			if j := strings.IndexByte(series, '{'); j >= 0 {
				name = series[:j]
			}
			if strings.HasSuffix(name, "_bucket") {
				continue
			}
			v, err := strconv.ParseFloat(line[i+1:], 64)
			if err != nil {
				continue
			}
			out[svc+"|"+series] = v
		}
	}
	return out
}
