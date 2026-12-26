package homelabmetrics

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

const hostile = "critical\"} 9\nartex_owned{x=\"target-host.internal\"} 1 http://10.0.0.5/"

var hostileBytes = []string{"target-host", "10.0.0.5", "artex_owned", "http://", `"} 9`}

func scrape(t *testing.T, h http.Handler) string {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("scrape status %d", rec.Code)
	}
	return rec.Body.String()
}

func resetProcess(t *testing.T) {
	t.Helper()
	saved, wasOn := process, enabled.Load()
	process = newProcessState()
	enabled.Store(true)
	t.Cleanup(func() { process = saved; enabled.Store(wasOn) })
}

func assertNoHostileBytes(t *testing.T, out string) {
	t.Helper()
	for _, s := range hostileBytes {
		if strings.Contains(out, s) {
			t.Fatalf("scrape output contains %q:\n%s", s, out)
		}
	}
}

func TestClosedSetsKeepTextOut(t *testing.T) {
	resetProcess(t)
	TaskRunStarted(hostile)
	TaskRunEnded(hostile, hostile)
	CountFetch(hostile)
	CountFetch("refused")
	out := scrape(t, handler(hostile, &dbCache{}))
	assertNoHostileBytes(t, out)
	for _, line := range []string{
		`artex_build_info{rev="other",build="other"} 1`,
		`artex_task_runs_total{outcome="other"} 1`,
		`artex_task_runs_total{outcome="done"} 0`,
		`artex_fetch_requests_total{decision="other"} 1`,
		`artex_fetch_requests_total{decision="refused"} 1`,
		`artex_task_run_duration_seconds_count 1`,
		"artex_scope_targets 0",
	} {
		if !strings.Contains(out, line+"\n") {
			t.Fatalf("missing %q in:\n%s", line, out)
		}
	}
	if got := closed("other", severities); got != other {
		t.Fatalf("closed(other) = %q", got)
	}
}

func TestTaskRunCountedOncePerRun(t *testing.T) {
	resetProcess(t)
	TaskRunStarted("7")
	TaskRunEnded("7", "done")
	TaskRunEnded("7", "done")
	TaskRunStarted("7")
	TaskRunEnded("7", "timeout")
	TaskRunEnded("8", "failed")
	if n := len(process.started); n != 0 {
		t.Fatalf("%d runs still tracked after every run ended", n)
	}
	out := scrape(t, handler("0123abc", &dbCache{}))
	for _, line := range []string{
		`artex_build_info{rev="0123abc",build="rev"} 1`,
		`artex_task_runs_total{outcome="done"} 1`,
		`artex_task_runs_total{outcome="timeout"} 1`,
		`artex_task_runs_total{outcome="failed"} 0`,
		`artex_task_run_duration_seconds_count 2`,
	} {
		if !strings.Contains(out, line+"\n") {
			t.Fatalf("missing %q in:\n%s", line, out)
		}
	}
}

func TestHooksKeepNoStateWhenOff(t *testing.T) {
	resetProcess(t)
	enabled.Store(false)
	for i := 0; i < 50000; i++ {
		id := fmt.Sprint(i)
		TaskRunStarted(id)
		if i%5 != 0 {
			TaskRunEnded(id, "done")
		}
		CountFetch("admitted")
	}
	if n := len(process.started); n != 0 {
		t.Fatalf("listener off: %d runs tracked", n)
	}
	for _, v := range append(append([]float64(nil), process.runs...), process.fetches...) {
		if v != 0 {
			t.Fatalf("listener off: counters %v %v", process.runs, process.fetches)
		}
	}
	for _, c := range process.runTime.counts {
		if c != 0 {
			t.Fatal("listener off: a run duration was observed")
		}
	}
}

func TestOpenRunsBounded(t *testing.T) {
	resetProcess(t)
	for i := 0; i < 3*maxOpenRuns; i++ {
		TaskRunStarted(fmt.Sprint("open-", i))
		if n := len(process.started); n > maxOpenRuns {
			t.Fatalf("%d runs tracked, cap %d", n, maxOpenRuns)
		}
	}
	if _, kept := process.started["open-0"]; kept {
		t.Fatal("the oldest open run was kept past the cap")
	}
	last := fmt.Sprint("open-", 3*maxOpenRuns-1)
	if _, kept := process.started[last]; !kept {
		t.Fatal("the newest open run was dropped")
	}
	for i := 0; i < 50000; i++ {
		id := fmt.Sprint("run-", i)
		TaskRunStarted(id)
		TaskRunEnded(id, "done")
		TaskRunEnded(id, "done")
	}
	if n := len(process.started); n > maxOpenRuns {
		t.Fatalf("%d runs tracked after 50000 finished runs, cap %d", n, maxOpenRuns)
	}
	TaskRunEnded(last, "failed")
	if got := process.runs[process.runIndex["done"]]; got != 50000 {
		t.Fatalf("done runs = %v, want 50000", got)
	}
	if got := process.runs[process.runIndex["failed"]]; got != 1 {
		t.Fatalf("failed runs = %v, want 1", got)
	}
}

func TestListenerAbsentWhenUnset(t *testing.T) {
	t.Setenv(AddrEnv, "")
	addr, err := Start(context.Background(), "dev", nil)
	if enabled.Load() {
		t.Fatal("hooks enabled with the listener off")
	}
	if addr != nil || err != nil {
		t.Fatalf("Start with %s unset = %v, %v; want nothing started", AddrEnv, addr, err)
	}
	t.Setenv(AddrEnv, "   ")
	if addr, err := Start(context.Background(), "dev", nil); addr != nil || err != nil {
		t.Fatalf("Start with a blank %s = %v, %v; want nothing started", AddrEnv, addr, err)
	}
}

func TestListenerServesOnlyGetMetrics(t *testing.T) {
	t.Setenv(AddrEnv, "127.0.0.1:0")
	wasOn := enabled.Load()
	t.Cleanup(func() { enabled.Store(wasOn) })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr, err := Start(ctx, "dev", nil)
	if err != nil || addr == nil {
		t.Fatalf("Start = %v, %v", addr, err)
	}
	base := "http://" + addr.String()
	cases := []struct {
		method, path string
		code         int
	}{
		{http.MethodGet, "/metrics", http.StatusOK},
		{http.MethodPost, "/metrics", http.StatusMethodNotAllowed},
		{http.MethodGet, "/", http.StatusNotFound},
		{http.MethodGet, "/metrics/x", http.StatusNotFound},
		{http.MethodGet, "/api/health", http.StatusNotFound},
	}
	for _, c := range cases {
		req, _ := http.NewRequest(c.method, base+c.path, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != c.code {
			t.Fatalf("%s %s = %d, want %d", c.method, c.path, resp.StatusCode, c.code)
		}
		if c.code == http.StatusOK && !strings.Contains(string(body), "artex_metrics_database_up 0\n") {
			t.Fatalf("GET /metrics without a database:\n%s", body)
		}
	}
}

func TestScrapeWithDatabaseDown(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close()
		}
	}()
	db, err := sql.Open("pgx", "postgres://nobody@"+ln.Addr().String()+"/none?sslmode=disable&connect_timeout=60")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	saved := queryTimeout
	queryTimeout = 300 * time.Millisecond
	defer func() { queryTimeout = saved }()

	start := time.Now()
	out := scrape(t, handler("dev", &dbCache{db: db}))
	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("scrape with a hanging database took %s", took)
	}
	if !strings.Contains(out, `artex_build_info{rev="none",build="dev"} 1`+"\n") ||
		!strings.Contains(out, "artex_metrics_database_up 0\n") {
		t.Fatalf("process metrics or the database mark missing:\n%s", out)
	}
	for _, name := range []string{"artex_tasks", "artex_findings", "artex_llm_calls_total", "artex_llm_tokens_total", "artex_llm_call_duration_seconds", "artex_metrics_ledger_caught_up"} {
		if strings.Contains(out, name+"{") || strings.Contains(out, "# TYPE "+name+" ") {
			t.Fatalf("%s exported while the database is down:\n%s", name, out)
		}
	}
}
