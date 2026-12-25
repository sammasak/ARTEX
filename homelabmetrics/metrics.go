package homelabmetrics

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"
)

// AddrEnv names the listen address of the metrics listener. Unset or empty
// starts nothing.
const AddrEnv = "ARTEX_METRICS_ADDR"

const other = "other"

var (
	taskStatuses    = []string{"created", "running", "paused", "done", "failed", "timeout", other}
	runOutcomes     = []string{"done", "failed", "timeout", other}
	severities      = []string{"critical", "high", "medium", "low", other}
	findingStatuses = []string{"pending", "in_progress", "confirmed", "resolved", "fixed",
		"false_positive", "ignored", "duplicate", "risk_accepted", other}
	llmOutcomes    = []string{"ok", "error", other}
	directions     = []string{"input", "output"}
	fetchDecisions = []string{"admitted", "refused", other}

	runBounds = []float64{60, 300, 600, 1800, 3600, 7200, 14400, 28800}
	llmBounds = []float64{0.5, 1, 2, 5, 10, 20, 30, 60, 120, 300}

	hexRev = regexp.MustCompile(`^[0-9a-f]{7,40}$`)
)

// closed returns v when it is a member of set, else "other".
func closed(v string, set []string) string {
	for _, s := range set {
		if s == v && s != other {
			return v
		}
	}
	return other
}

func index(set []string) map[string]int {
	m := make(map[string]int, len(set))
	for i, s := range set {
		m[s] = i
	}
	return m
}

type processState struct {
	mu       sync.Mutex
	started  map[string]time.Time
	ended    map[string]bool
	runs     []float64
	runTime  *histogram
	fetches  []float64
	targets  float64
	runIndex map[string]int
	fetchIdx map[string]int
}

func newProcessState() *processState {
	return &processState{
		started:  map[string]time.Time{},
		ended:    map[string]bool{},
		runs:     make([]float64, len(runOutcomes)),
		runTime:  newHistogram(runBounds),
		fetches:  make([]float64, len(fetchDecisions)),
		runIndex: index(runOutcomes),
		fetchIdx: index(fetchDecisions),
	}
}

var process = newProcessState()

// TaskRunStarted records the start of a task run. A start while the task's run
// is already open keeps the first start. The id is a map key only and is never
// exported.
func TaskRunStarted(taskID string) {
	process.mu.Lock()
	defer process.mu.Unlock()
	if _, open := process.started[taskID]; !open {
		process.started[taskID] = time.Now()
	}
	delete(process.ended, taskID)
}

// TaskRunEnded counts a run that reached a terminal status, once per run,
// under its outcome, and observes its duration when this process saw it start.
// A second terminal write for the same run is not counted again.
func TaskRunEnded(taskID, status string) {
	process.mu.Lock()
	defer process.mu.Unlock()
	if process.ended[taskID] {
		return
	}
	process.ended[taskID] = true
	process.runs[process.runIndex[closed(status, runOutcomes)]]++
	if at, open := process.started[taskID]; open {
		process.runTime.observe(time.Since(at).Seconds())
		delete(process.started, taskID)
	}
}

// CountFetch counts one fetch decision: "admitted" or "refused"; anything else
// is counted as "other". The fetch patch calls it.
func CountFetch(decision string) {
	process.mu.Lock()
	defer process.mu.Unlock()
	process.fetches[process.fetchIdx[closed(decision, fetchDecisions)]]++
}

// SetScopeTargets sets the number of manifest tuples the run may reach. The
// fetch patch calls it.
func SetScopeTargets(n int) {
	process.mu.Lock()
	defer process.mu.Unlock()
	process.targets = float64(n)
}

func buildLabels(version string) []label {
	switch {
	case hexRev.MatchString(version):
		return []label{{"rev", version}, {"build", "rev"}}
	case version == "dev":
		return []label{{"rev", "none"}, {"build", "dev"}}
	}
	return []label{{"rev", other}, {"build", other}}
}

func setSamples(labelName string, set []string, values []float64) []sample {
	out := make([]sample, len(set))
	for i, v := range set {
		out[i] = sample{labels: []label{{labelName, v}}, value: values[i]}
	}
	return out
}

func (p *processState) families(version string) []family {
	p.mu.Lock()
	defer p.mu.Unlock()
	return []family{
		{name: "artex_build_info", help: "Build of this ARTEX process; the value is always 1.", kind: "gauge",
			samples: []sample{{labels: buildLabels(version), value: 1}}},
		{name: "artex_task_runs_total", help: "Task runs that reached a terminal status in this process, by outcome.", kind: "counter",
			samples: setSamples("outcome", runOutcomes, append([]float64(nil), p.runs...))},
		{name: "artex_task_run_duration_seconds", help: "Duration of the task runs this process saw start and end.", kind: "histogram",
			hist: p.runTime.clone()},
		{name: "artex_scope_targets", help: "Manifest tuples the run may reach; set by the fetch patch, 0 until then.", kind: "gauge",
			samples: []sample{{value: p.targets}}},
		{name: "artex_fetch_requests_total", help: "Fetch decisions, by decision; counted by the fetch patch, 0 until then.", kind: "counter",
			samples: setSamples("decision", fetchDecisions, append([]float64(nil), p.fetches...))},
	}
}

var (
	queryTimeout = 2 * time.Second
	cacheFor     = 5 * time.Second
)

type dbCache struct {
	mu   sync.Mutex
	db   *sql.DB
	at   time.Time
	fams []family
	err  error
}

func (c *dbCache) families() ([]family, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.db == nil {
		return nil, errors.New("no database")
	}
	if !c.at.IsZero() && time.Since(c.at) < cacheFor {
		return c.fams, c.err
	}
	ctx, cancel := context.WithTimeout(context.Background(), queryTimeout)
	defer cancel()
	c.fams, c.err = readDatabase(ctx, c.db)
	c.at = time.Now()
	return c.fams, c.err
}

func readDatabase(ctx context.Context, db *sql.DB) ([]family, error) {
	tasks := make([]float64, len(taskStatuses))
	ti := index(taskStatuses)
	rows, err := db.QueryContext(ctx, `SELECT status, count(*) FROM tasks WHERE deleted_at IS NULL GROUP BY status`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var s string
		var n float64
		if err := rows.Scan(&s, &n); err != nil {
			rows.Close()
			return nil, err
		}
		tasks[ti[closed(s, taskStatuses)]] += n
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	si, fi := index(severities), index(findingStatuses)
	findings := make([][]float64, len(severities))
	for i := range findings {
		findings[i] = make([]float64, len(findingStatuses))
	}
	rows, err = db.QueryContext(ctx, `SELECT severity, status, count(*) FROM findings GROUP BY severity, status`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var sev, st string
		var n float64
		if err := rows.Scan(&sev, &st, &n); err != nil {
			rows.Close()
			return nil, err
		}
		findings[si[closed(sev, severities)]][fi[closed(st, findingStatuses)]] += n
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	var buckets strings.Builder
	for _, b := range llmBounds {
		fmt.Fprintf(&buckets, ", count(*) FILTER (WHERE latency_ms <= %d)", int(b*1000))
	}
	calls := make([]float64, len(llmOutcomes))
	tokens := make([]float64, len(directions))
	li := index(llmOutcomes)
	lat := newHistogram(llmBounds)
	rows, err = db.QueryContext(ctx, `SELECT COALESCE(status, ''), count(*), COALESCE(sum(input_tokens), 0),
COALESCE(sum(output_tokens), 0), COALESCE(sum(latency_ms), 0), count(latency_ms)`+buckets.String()+`
FROM llm_usage GROUP BY 1`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var st string
		var n, in, out, latMs, latN float64
		under := make([]float64, len(llmBounds))
		dest := []any{&st, &n, &in, &out, &latMs, &latN}
		for i := range under {
			dest = append(dest, &under[i])
		}
		if err := rows.Scan(dest...); err != nil {
			rows.Close()
			return nil, err
		}
		calls[li[closed(st, llmOutcomes)]] += n
		tokens[0] += in
		tokens[1] += out
		prev := 0.0
		for i, u := range under {
			lat.counts[i] += uint64(u - prev)
			prev = u
		}
		lat.counts[len(llmBounds)] += uint64(latN - prev)
		lat.sum += latMs / 1000
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}

	var fsamples []sample
	for i, sev := range severities {
		for j, st := range findingStatuses {
			fsamples = append(fsamples, sample{labels: []label{{"severity", sev}, {"status", st}}, value: findings[i][j]})
		}
	}
	return []family{
		{name: "artex_tasks", help: "Tasks not deleted, by status.", kind: "gauge",
			samples: setSamples("status", taskStatuses, tasks)},
		{name: "artex_findings", help: "Findings, by severity and status.", kind: "gauge", samples: fsamples},
		{name: "artex_llm_calls_total", help: "Model calls in the usage ledger, by outcome.", kind: "counter",
			samples: setSamples("outcome", llmOutcomes, calls)},
		{name: "artex_llm_tokens_total", help: "Model tokens in the usage ledger, by direction; input includes cache reads and writes.", kind: "counter",
			samples: setSamples("direction", directions, tokens)},
		{name: "artex_llm_call_duration_seconds", help: "Latency of the model calls in the usage ledger that record one.", kind: "histogram",
			hist: lat},
	}, nil
}

func handler(version string, cache *dbCache) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/metrics" {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		fams := process.families(version)
		dbFams, err := cache.families()
		up := 1.0
		if err != nil {
			up = 0
			dbFams = nil
		}
		fams = append(fams, family{name: "artex_metrics_database_up",
			help: "1 when the last database read for this scrape succeeded; 0 leaves the database-backed series out.",
			kind: "gauge", samples: []sample{{value: up}}})
		fams = append(fams, dbFams...)
		var body bytes.Buffer
		if err := writeFamilies(&body, fams); err != nil {
			http.Error(w, "write failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write(body.Bytes())
	})
}

// Start serves GET /metrics on the address in ARTEX_METRICS_ADDR until ctx
// ends. With the variable unset or empty it starts nothing and returns a nil
// address. db may be nil: the database-backed series are then left out.
func Start(ctx context.Context, version string, db *sql.DB) (net.Addr, error) {
	addr := strings.TrimSpace(os.Getenv(AddrEnv))
	if addr == "" {
		return nil, nil
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	srv := &http.Server{
		Handler:           handler(version, &dbCache{db: db}),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
	}
	go func() {
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Printf("[metrics] serve: %v", err)
		}
	}()
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	return ln.Addr(), nil
}
