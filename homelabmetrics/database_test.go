package homelabmetrics

import (
	"context"
	"strings"
	"testing"

	pgdb "github.com/Autumn-27/artex/db"
)

func value(t *testing.T, fams []family, name string, labels ...label) float64 {
	t.Helper()
	for _, f := range fams {
		if f.name != name {
			continue
		}
		if f.hist != nil {
			var n uint64
			for _, c := range f.hist.counts {
				n += c
			}
			if len(labels) == 0 {
				return float64(n)
			}
			le := labels[0].value
			var cum uint64
			for i, b := range f.hist.bounds {
				cum += f.hist.counts[i]
				if formatFloat(b) == le {
					return float64(cum)
				}
			}
			t.Fatalf("%s has no bucket %s", name, le)
		}
		for _, s := range f.samples {
			if len(s.labels) != len(labels) {
				continue
			}
			match := true
			for i := range labels {
				match = match && s.labels[i] == labels[i]
			}
			if match {
				return s.value
			}
		}
	}
	t.Fatalf("no sample %s%v", name, labels)
	return 0
}

func TestDatabaseCountsUseClosedSets(t *testing.T) {
	pgdb.SuffixTestDatabase("homelabmetrics")
	dsn, _, err := pgdb.DSN()
	if err != nil {
		t.Skipf("postgres unavailable (%v): set ARTEX_PG_DSN; the package check fails on this skip", err)
	}
	d, err := pgdb.Open(dsn)
	if err != nil {
		t.Fatalf("open %s: %v", "ARTEX_PG_DSN", err)
	}
	defer d.Close()
	ctx := context.Background()

	before, err := readDatabase(ctx, d.DB)
	if err != nil {
		t.Fatal(err)
	}

	var exp int64
	if err := d.QueryRow(`INSERT INTO explorations(goal) VALUES ('g') RETURNING id`).Scan(&exp); err != nil {
		t.Fatal(err)
	}
	var exp2 int64
	if err := d.QueryRow(`INSERT INTO explorations(goal) VALUES ('g') RETURNING id`).Scan(&exp2); err != nil {
		t.Fatal(err)
	}
	mustExec := func(q string, args ...any) {
		t.Helper()
		if _, err := d.Exec(q, args...); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	mustExec(`INSERT INTO tasks(name, description, goal, exploration_id, status) VALUES ($1, $1, $1, $2, 'running')`, hostile, exp)
	mustExec(`INSERT INTO tasks(name, description, goal, exploration_id, status) VALUES ('target-host.internal', 'd', 'g', $1, 'done')`, exp2)
	mustExec(`INSERT INTO findings(name, severity, status, summary) VALUES ('target-host.internal', 'critical', 'confirmed', 'http://10.0.0.5/')`)
	mustExec(`INSERT INTO findings(name, severity, status, summary, evidence) VALUES ($1, $1, $1, $1, $1)`, hostile)
	mustExec(`INSERT INTO llm_usage(model, status, latency_ms, input_tokens, output_tokens) VALUES ('target-host.internal', 'ok', 1500, 100, 20)`)
	mustExec(`INSERT INTO llm_usage(status, input_tokens) VALUES ('error', 5)`)
	mustExec(`INSERT INTO llm_usage(model, status, latency_ms, input_tokens, output_tokens) VALUES ($1, $1, 400000, 1, 1)`, hostile)

	after, err := readDatabase(ctx, d.DB)
	if err != nil {
		t.Fatal(err)
	}
	delta := func(name string, labels ...label) float64 {
		return value(t, after, name, labels...) - value(t, before, name, labels...)
	}
	checks := []struct {
		got, want float64
		what      string
	}{
		{delta("artex_tasks", label{"status", "running"}), 1, "running task"},
		{delta("artex_tasks", label{"status", "done"}), 1, "done task"},
		{delta("artex_findings", label{"severity", "critical"}, label{"status", "confirmed"}), 1, "critical confirmed finding"},
		{delta("artex_findings", label{"severity", "other"}, label{"status", "other"}), 1, "hostile finding counted as other"},
		{delta("artex_llm_calls_total", label{"outcome", "ok"}), 1, "ok call"},
		{delta("artex_llm_calls_total", label{"outcome", "error"}), 1, "error call"},
		{delta("artex_llm_calls_total", label{"outcome", "other"}), 1, "hostile status counted as other"},
		{delta("artex_llm_tokens_total", label{"direction", "input"}), 106, "input tokens"},
		{delta("artex_llm_tokens_total", label{"direction", "output"}), 21, "output tokens"},
		{delta("artex_llm_call_duration_seconds"), 2, "calls with a latency"},
		{delta("artex_llm_call_duration_seconds", label{"le", "2"}), 1, "calls within 2 s"},
		{delta("artex_llm_call_duration_seconds", label{"le", "300"}), 1, "calls within 300 s"},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s: delta %v, want %v", c.what, c.got, c.want)
		}
	}

	resetProcess(t)
	out := scrape(t, handler("dev", &dbCache{db: d.DB}))
	assertNoHostileBytes(t, out)
	if !strings.Contains(out, "artex_metrics_database_up 1\n") || !strings.Contains(out, `artex_findings{severity="other",status="other"} `) {
		t.Fatalf("database-backed series missing:\n%s", out)
	}
}
