package agent

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/netip"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Autumn-27/artex/db"
	"github.com/Autumn-27/artex/evidence"
	"github.com/Autumn-27/artex/guard"
	"github.com/Autumn-27/artex/intercept"
)

var exchangeIDsLine = regexp.MustCompile(`exchange_ids: \[([0-9, ]*)\]`)

func resultExchangeIDs(t *testing.T, out string) []int64 {
	t.Helper()
	m := exchangeIDsLine.FindStringSubmatch(out)
	if m == nil {
		t.Fatalf("no exchange ids in %.300q", out)
	}
	var ids []int64
	for _, p := range strings.Split(m[1], ", ") {
		id, err := strconv.ParseInt(p, 10, 64)
		if err != nil {
			t.Fatalf("exchange id %q", p)
		}
		ids = append(ids, id)
	}
	return ids
}

// TestFetchStoresEachExchange: every admitted request, each redirect hop
// included, is stored with its tuple, URL, status, headers as bytes, body
// length, digest and a prefix of at most 64 KiB.
func TestFetchStoresEachExchange(t *testing.T) {
	big := strings.Repeat("b", 100<<10)
	target := newFixture(t, func(path string) fixtureReply {
		if strings.HasPrefix(path, "/go") {
			return fixtureReply{status: 302, headers: map[string]string{"Location": "/big", "X-Hostile": "not interpreted"}}
		}
		return fixtureReply{status: 200, headers: map[string]string{"Content-Type": "text/plain"}, body: big}
	})
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}}})
	out, isErr := fetchCall(t, f, target.url("/go?q=1#frag"))
	if isErr {
		t.Fatalf("fetch: %.300s", out)
	}
	if ids := resultExchangeIDs(t, out); !slices.Equal(ids, []int64{1, 2}) {
		t.Fatalf("result names exchanges %v, want [1 2]", ids)
	}
	rows := storeOf(f).list()
	if len(rows) != 2 || len(rows) != target.gets() {
		t.Fatalf("%d stored exchanges, %d GETs", len(rows), target.gets())
	}
	hop, last := rows[0], rows[1]
	want := db.FetchExchange{RunID: "r1", TaskID: 1, Listener: "l0", Scheme: "http", Host: "app.example.test", Address: "127.0.0.1", Port: target.port()}
	for i, r := range rows {
		got := r.ex
		got.At, got.URL = time.Time{}, ""
		if got != want || r.ex.At.IsZero() || r.res == nil {
			t.Fatalf("exchange %d = %+v (result %v), want %+v", i, r.ex, r.res, want)
		}
	}
	if hop.ex.URL != target.url("/go?q=1") || last.ex.URL != target.url("/big") {
		t.Fatalf("stored URLs %q and %q", hop.ex.URL, last.ex.URL)
	}
	if hop.res.Status != 302 || hop.res.BodyLength != 0 || !bytes.Contains(hop.res.Headers, []byte("Location: /big\r\n")) {
		t.Fatalf("redirect hop %+v", hop.res)
	}
	sum := sha256.Sum256([]byte(big))
	if last.res.Status != 200 || last.res.BodyLength != int64(len(big)) || !bytes.Equal(last.res.BodySHA256, sum[:]) ||
		!bytes.Equal(last.res.BodyPrefix, []byte(big[:captureBodyPrefix])) || last.res.HeaderBytes <= 0 ||
		!bytes.Contains(last.res.Headers, []byte("Content-Type: text/plain\r\n")) {
		t.Fatalf("answer stored as status %d, length %d, prefix %d, header bytes %d", last.res.Status, last.res.BodyLength, len(last.res.BodyPrefix), last.res.HeaderBytes)
	}
}

func TestFetchRefusesWhenTheExchangeCannotBeStored(t *testing.T) {
	target := newFixture(t, nil)
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}}})
	storeOf(f).failNext = true
	if out, isErr := fetchCall(t, f, target.url("/x")); !isErr || !strings.Contains(out, "could not be stored") {
		t.Fatalf("fetched without a stored exchange: %q", out)
	}
	if n := target.connections(); n != 0 {
		t.Fatalf("the target saw %d connections", n)
	}
	if res, err := f.call(context.Background(), nil, 1, target.url("/x")); err != nil || !res.IsError {
		t.Fatalf("a call with no store ran: %+v %v", res, err)
	}
	if res, _ := f.call(context.Background(), storeOf(f), 0, target.url("/x")); !res.IsError {
		t.Fatalf("a call with no task ran: %+v", res)
	}
	if n := target.connections(); n != 0 {
		t.Fatalf("the target saw %d connections", n)
	}
}

// TestFetchEndsWhenCaptureIsFull: a request is admitted only while its largest
// capture (64 KiB of body and 64 KiB of headers) fits the run's capture; after
// that fetching ends, and the capture is never passed.
func TestFetchEndsWhenCaptureIsFull(t *testing.T) {
	target := newFixture(t, func(string) fixtureReply { return fixtureReply{status: 200, body: strings.Repeat("c", 400)} })
	capture := captureBodyPrefix + maxFetchHeaderBytes + 2000
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}}, capture: capture})
	ok := 0
	var last string
	for i := 0; i < 50; i++ {
		out, isErr := fetchCall(t, f, target.url("/c"))
		if isErr {
			last = out
			break
		}
		ok++
	}
	if ok == 0 || ok >= 50 || !strings.Contains(last, "capture is full") {
		t.Fatalf("%d calls before the refusal %q", ok, last)
	}
	if out, isErr := fetchCall(t, f, target.url("/c")); !isErr || !strings.Contains(out, "capture is full") {
		t.Fatalf("fetching did not stay ended: %q", out)
	}
	if n := target.connections(); n != ok {
		t.Fatalf("%d connections for %d admitted calls", n, ok)
	}
	totals, _ := storeOf(f).FetchRunTotals(context.Background(), "r1")
	if totals.CaptureBytes > int64(capture) || totals.Requests != ok {
		t.Fatalf("stored capture %d of %d, %d requests", totals.CaptureBytes, capture, totals.Requests)
	}
}

// TestFetchCountsHeaderBytes: response headers count toward the response byte
// total and the capture, redirect hops included.
func TestFetchCountsHeaderBytes(t *testing.T) {
	wide := strings.Repeat("h", 60<<10)
	target := newFixture(t, func(path string) fixtureReply {
		if path == "/go" {
			return fixtureReply{status: 302, headers: map[string]string{"Location": "/end", "X-Wide": wide}}
		}
		return fixtureReply{status: 200, headers: map[string]string{"X-Wide": wide}, body: "x"}
	})
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}}})
	if out, isErr := fetchCall(t, f, target.url("/go")); isErr {
		t.Fatalf("fetch: %.200s", out)
	}
	if _, used := f.counts(); used < 2*int64(len(wide))+1 {
		t.Fatalf("counted %d response bytes for two answers with %d header bytes each", used, len(wide))
	}
	totals, _ := storeOf(f).FetchRunTotals(context.Background(), "r1")
	if totals.CaptureBytes < 2*int64(len(wide)) {
		t.Fatalf("capture %d leaves the headers out", totals.CaptureBytes)
	}
	// The byte total holds with headers: room for one more largest answer only.
	f.mu.Lock()
	f.bytes = maxFetchTotalBytes - maxFetchBytesEach - maxFetchHeaderBytes + 1
	f.mu.Unlock()
	before := target.connections()
	if out, isErr := fetchCall(t, f, target.url("/end")); !isErr {
		t.Fatalf("a call that could pass 200 MiB with its headers ran: %.200s", out)
	}
	if target.connections() != before {
		t.Fatal("the refused call was dialled")
	}
}

// TestFetchTotalsSurviveRestart: a new process (a new fetcher) reads the run's
// totals back from the stored exchanges before its first request; another
// run's rows do not count.
func TestFetchTotalsSurviveRestart(t *testing.T) {
	target := newFixture(t, nil)
	m := testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}}, requests: 3}
	first := mustFetcher(t, m)
	store := storeOf(first)
	for i := 0; i < 2; i++ {
		if out, isErr := fetchCall(t, first, target.url("/a")); isErr {
			t.Fatalf("call %d: %s", i, out)
		}
	}
	other := db.FetchExchange{RunID: "another-run", TaskID: 1, Listener: "l0", Scheme: "http", Host: "app.example.test", Address: "127.0.0.1", Port: target.port(), URL: "x"}
	if _, err := store.BeginFetchExchange(context.Background(), other); err != nil {
		t.Fatal(err)
	}
	second := mustFetcher(t, m)
	call := func() (string, bool) {
		in, _ := json.Marshal(map[string]any{"url": target.url("/b")})
		res, err := second.tool(store, 1).Call(context.Background(), in, nil)
		if err != nil {
			t.Fatal(err)
		}
		return res.Flatten(), res.IsError
	}
	if out, isErr := call(); isErr {
		t.Fatalf("the third request of the run was refused: %s", out)
	}
	if out, isErr := call(); !isErr || !strings.Contains(out, "request total") {
		t.Fatalf("the fourth request of the run ran after a restart: %q", out)
	}
	if n := target.connections(); n != 3 {
		t.Fatalf("%d connections, want 3", n)
	}
	// An exchange admitted but never finished counts as the largest answer.
	third := mustFetcher(t, testManifest{tuples: m.tuples, bytes: 2 * (maxFetchBytesEach + maxFetchHeaderBytes)})
	open := newMemExchanges()
	open.seed = db.FetchTotals{Requests: 2, Open: 2}
	if res, _ := third.call(context.Background(), open, 1, target.url("/c")); !res.IsError || !strings.Contains(res.Flatten(), "response byte total") {
		t.Fatalf("two unfinished exchanges did not reserve the byte total: %+v", res)
	}
	if n := target.connections(); n != 3 {
		t.Fatalf("%d connections, want 3", n)
	}
}

// TestFetchManifestRefusesLocalTupleAddresses: with the production address
// check, a tuple at a loopback, link-local, unspecified, multicast or
// broadcast address fails the manifest; the environment path has no seam.
func TestFetchManifestRefusesLocalTupleAddresses(t *testing.T) {
	for _, addr := range []string{"127.0.0.1", "127.8.9.10", "::1", "::ffff:127.0.0.1", "169.254.169.254", "fe80::1",
		"0.0.0.0", "::", "224.0.0.1", "ff02::1", "255.255.255.255"} {
		m := testManifest{tuples: []testTuple{{"http", "app.example.test", addr, 8080}}}
		if f, err := loadManifestFetcher(writeManifest(t, m.json()), time.Now); err == nil || f != nil {
			t.Errorf("a tuple at %s loaded", addr)
		}
		t.Setenv(fetchManifestEnv, writeManifest(t, m.json()))
		if manifestFetcherFromEnv() != nil {
			t.Errorf("a tuple at %s loaded from the environment", addr)
		}
	}
	for _, addr := range []string{"10.0.0.5", "192.168.1.20", "fd00::5", "203.0.113.7"} {
		m := testManifest{tuples: []testTuple{{"http", "app.example.test", addr, 8080}}}
		if _, err := loadManifestFetcher(writeManifest(t, m.json()), time.Now); err != nil {
			t.Errorf("a tuple at %s refused: %v", addr, err)
		}
	}
	if !publicTupleAddress(netip.MustParseAddr("10.0.0.5")) || publicTupleAddress(netip.MustParseAddr("127.0.0.1")) {
		t.Fatal("publicTupleAddress")
	}
}

// --- report_finding and the database ---

type exchangeFixture struct {
	d      *db.DB
	taskA  *db.Task
	taskB  *db.Task
	storeA *db.ExplorationStore
	storeB *db.ExplorationStore
}

func newExchangeFixture(t *testing.T) *exchangeFixture {
	t.Helper()
	d := testDB(t)
	t.Cleanup(func() { d.Close() })
	fx := &exchangeFixture{d: d}
	for _, p := range []**db.Task{&fx.taskA, &fx.taskB} {
		task, err := d.CreateTask("fetch evidence", "fixture", nil, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { d.DeleteTask(task.ID) })
		*p = task
	}
	fx.storeA, fx.storeB = d.Exploration(fx.taskA.ExplorationID), d.Exploration(fx.taskB.ExplorationID)
	return fx
}

func (fx *exchangeFixture) exchange(t *testing.T, s *db.ExplorationStore, taskID int64, host string, status int) int64 {
	t.Helper()
	return fx.exchangeIn(t, s, "r1", taskID, host, status)
}

func (fx *exchangeFixture) exchangeIn(t *testing.T, s *db.ExplorationStore, runID string, taskID int64, host string, status int) int64 {
	t.Helper()
	id, err := s.BeginFetchExchange(context.Background(), db.FetchExchange{RunID: runID, TaskID: taskID, At: time.Now(),
		Listener: "svc-" + host, Scheme: "https", Host: host, Address: "10.0.0.5", Port: 8443, URL: "https://" + host + ":8443/"})
	if err != nil {
		t.Fatal(err)
	}
	if status > 0 {
		if err := s.FinishFetchExchange(context.Background(), id, db.FetchExchangeResult{Status: status, Headers: []byte("HTTP/1.1 200 OK\r\n"), BodyLength: 2, BodyPrefix: []byte("ok")}); err != nil {
			t.Fatal(err)
		}
	}
	return id
}

func (fx *exchangeFixture) asset(t *testing.T) int64 {
	t.Helper()
	id, err := fx.d.Assets().UpsertIP(db.UpsertIPReq{IP: "198.51.100.77", TaskID: fx.taskA.ID})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func (fx *exchangeFixture) findings(t *testing.T, taskID int64) int {
	t.Helper()
	var n int
	if err := fx.d.QueryRow(`SELECT count(*) FROM findings WHERE task_id=$1`, taskID).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func withManifestLoaded(t *testing.T) {
	t.Helper()
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", 8080}}})
	restore := manifestFetch
	manifestFetch = f
	t.Cleanup(func() { manifestFetch = restore })
}

// TestReportFindingRequiresTaskExchanges: with a manifest, a finding must name
// answered exchanges of its own task, on one service; the finding's service,
// host and port are theirs, and the model's asset ids are not stored.
func TestReportFindingRequiresTaskExchanges(t *testing.T) {
	withManifestLoaded(t)
	fx := newExchangeFixture(t)
	good := fx.exchange(t, fx.storeA, fx.taskA.ID, "app.example.test", 200)
	good2 := fx.exchange(t, fx.storeA, fx.taskA.ID, "app.example.test", 404)
	otherService := fx.exchange(t, fx.storeA, fx.taskA.ID, "api.example.test", 200)
	unanswered := fx.exchange(t, fx.storeA, fx.taskA.ID, "app.example.test", 0)
	otherTask := fx.exchange(t, fx.storeB, fx.taskB.ID, "app.example.test", 200)
	otherRun := fx.exchangeIn(t, fx.storeA, "an-earlier-run", fx.taskA.ID, "app.example.test", 200)
	ts := NewToolSet(nil, "")
	ts.ts, ts.taskID, ts.worker = fx.storeA, fx.taskA.ID, "fixture"
	ts.SetFindingRecorder(evidence.New(fx.d, nil, t.TempDir()))
	tl := ts.addFinding()
	asset := fx.asset(t)
	required, _ := tl.InputSchema()["required"].([]string)
	if !slices.Contains(required, "exchange_ids") {
		t.Fatalf("exchange_ids not required: %v", required)
	}
	call := func(extra string) (string, bool) {
		res, err := tl.Call(t.Context(), json.RawMessage(fmt.Sprintf(`{"vulnclass":"INFO","severity":"low","summary":"fixture","evidence":"e","asset_ids":[%d]`, asset)+extra+`}`), nil)
		if err != nil {
			t.Fatal(err)
		}
		return res.Flatten(), res.IsError
	}
	for _, extra := range []string{
		"",
		`,"exchange_ids":[]`,
		`,"exchange_ids":null`,
		`,"exchange_ids":"` + strconv.FormatInt(good, 10) + `"`,
		`,"exchange_ids":[0]`,
		`,"exchange_ids":[-1]`,
		fmt.Sprintf(`,"exchange_ids":[%d]`, otherTask+1000000),
		fmt.Sprintf(`,"exchange_ids":[%d]`, otherTask),
		fmt.Sprintf(`,"exchange_ids":[%d,%d]`, good, otherTask),
		fmt.Sprintf(`,"exchange_ids":[%d]`, unanswered),
		fmt.Sprintf(`,"exchange_ids":[%d]`, otherRun),
		fmt.Sprintf(`,"exchange_ids":[%d,%d]`, good, otherRun),
		fmt.Sprintf(`,"exchange_ids":[%d,%d]`, good, otherService),
	} {
		if out, isErr := call(extra); !isErr {
			t.Errorf("finding with %q recorded: %s", extra, out)
		}
	}
	if n := fx.findings(t, fx.taskA.ID); n != 0 {
		t.Fatalf("%d findings after refusals", n)
	}
	out, isErr := call(fmt.Sprintf(`,"exchange_ids":[%d,"%d",%d]`, good, good2, good))
	if isErr {
		t.Fatalf("finding on its own exchanges refused: %s", out)
	}
	var rec db.RecordedFinding
	if err := json.Unmarshal([]byte(strings.SplitN(out, "\n", 2)[1]), &rec); err != nil {
		t.Fatal(err)
	}
	want := db.FetchTarget{Service: "svc-app.example.test", Scheme: "https", Host: "app.example.test", Port: 8443}
	if rec.Fetch == nil || *rec.Fetch != want {
		t.Fatalf("finding target %+v, want %+v", rec.Fetch, want)
	}
	var bound []int64
	rows, err := fx.d.Query(`SELECT exchange_id FROM finding_fetch_exchanges WHERE finding_id=$1 ORDER BY exchange_id`, rec.FindingID)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id int64
		rows.Scan(&id)
		bound = append(bound, id)
	}
	rows.Close()
	if !slices.Equal(bound, []int64{good, good2}) {
		t.Fatalf("bound exchanges %v, want %v", bound, []int64{good, good2})
	}
	f, err := fx.d.GetFinding(rec.FindingID)
	if err != nil || len(f.AssetIDs) != 0 {
		t.Fatalf("model asset ids stored: %+v %v", f, err)
	}
	if n := fx.findings(t, fx.taskA.ID); n != 1 {
		t.Fatalf("%d findings, want 1", n)
	}
}

// reportFindingSchemaAtBase is the sha256 of report_finding's name,
// description and schema at cad4ee3e, with no manifest.
const reportFindingSchemaAtBase = "838be4179b7c851937a90ba88201395bb51fc81c9e4fe14b0b4d46fad3473d32"

// TestReportFindingWithoutManifestUnchanged: with no manifest, report_finding
// is upstream's: the same schema as cad4ee3e, no exchange needed, the model's
// asset ids stored, a targetless finding recorded as before.
func TestReportFindingWithoutManifestUnchanged(t *testing.T) {
	if manifestFetch != nil {
		t.Fatal("a manifest is loaded in the test process")
	}
	tl := NewToolSet(nil, "").addFinding()
	b, _ := json.Marshal(map[string]any{"name": tl.Name(), "description": tl.Description(), "schema": tl.InputSchema()})
	if got := fmt.Sprintf("%x", sha256.Sum256(b)); got != reportFindingSchemaAtBase {
		t.Fatalf("report_finding with no manifest changed: %s", got)
	}
	fx := newExchangeFixture(t)
	ts := NewToolSet(nil, "")
	ts.ts, ts.taskID, ts.worker = fx.storeA, fx.taskA.ID, "fixture"
	ts.SetFindingRecorder(evidence.New(fx.d, nil, t.TempDir()))
	asset := fx.asset(t)
	res, err := ts.addFinding().Call(t.Context(), json.RawMessage(fmt.Sprintf(`{"vulnclass":"TCP","severity":"low","summary":"targetless","evidence":"output","asset_ids":[%d]}`, asset)), nil)
	if err != nil || res.IsError {
		t.Fatalf("a finding with no exchange was refused with no manifest: %v %s", err, res.Flatten())
	}
	var rec db.RecordedFinding
	if err := json.Unmarshal([]byte(strings.SplitN(res.Flatten(), "\n", 2)[1]), &rec); err != nil {
		t.Fatal(err)
	}
	if rec.Fetch != nil || strings.Contains(res.Flatten(), "fetch_target") {
		t.Fatalf("a fetch target with no manifest: %s", res.Flatten())
	}
	f, err := fx.d.GetFinding(rec.FindingID)
	if err != nil || !slices.Equal(f.AssetIDs, []int64{asset}) {
		t.Fatalf("asset ids %+v (err %v), want the model's", f, err)
	}
}

// gateTables counts the rows the target gate would write for a task: pin
// requests, pins, and the stored exemption list and its log.
func gateTables(t *testing.T, d *db.DB, taskID int64) string {
	t.Helper()
	var requests, pins, log int
	tid := strconv.FormatInt(taskID, 10)
	if err := d.QueryRow(`SELECT count(*) FROM intercept_pending WHERE task_id=$1`, tid).Scan(&requests); err != nil {
		t.Fatal(err)
	}
	if err := d.QueryRow(`SELECT count(*) FROM target_pins WHERE task_id=$1`, taskID).Scan(&pins); err != nil {
		t.Fatal(err)
	}
	if err := d.QueryRow(`SELECT count(*) FROM target_gate_exemption_log`).Scan(&log); err != nil {
		t.Fatal(err)
	}
	exempt, _, _ := d.GetSetting(db.SettingTargetExemptHosts)
	return fmt.Sprintf("requests=%d pins=%d exemptions=%q log=%d", requests, pins, exempt, log)
}

// TestWorkerFetchGateTablesStayEmpty: a worker session under the task's real
// guard. With the gate off (the shipped state) off-manifest calls are refused
// undialled, the manifest call runs with no wait and is stored, and no pin
// request, pin or exemption is written. With the gate forced on, the
// off-manifest calls are still never dialled.
func TestWorkerFetchGateTablesStayEmpty(t *testing.T) {
	for _, gate := range []bool{false, true} {
		t.Run(fmt.Sprintf("gate=%v", gate), func(t *testing.T) {
			fx := newExchangeFixture(t)
			_, proxy := noLookups(t)
			target := newFixture(t, nil)
			other := newFixture(t, nil)
			f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}}})
			restore := manifestFetch
			manifestFetch = f
			t.Cleanup(func() { manifestFetch = restore })
			ic := intercept.New(fx.d)
			ctx := intercept.WithTargetScope(context.Background(), intercept.TargetScope{
				TaskID: strconv.FormatInt(fx.taskA.ID, 10), Enabled: func() bool { return gate }, WaitBound: 300 * time.Millisecond, Interceptor: ic,
			})
			before := gateTables(t, fx.d, fx.taskA.ID)
			urls := []string{
				fmt.Sprintf("http://other.example.test:%d/", other.port()),
				fmt.Sprintf("http://app.example.test:%d/", other.port()),
				fmt.Sprintf("http://127.0.0.1:%d/", other.port()),
				target.url("/in-scope"),
			}
			start := time.Now()
			run := workerSessionWithFetchOn(t, ctx, urls, taskExchanges(fx.storeA, fx.taskA.ID), fx.taskA.ID, guard.NewWithInterceptor(ic).Hooks())
			if other.connections() != 0 || proxy.connections() != 0 {
				t.Fatalf("off-manifest reached: other %d, proxy %d", other.connections(), proxy.connections())
			}
			for i, r := range run.results[:3] {
				if !r.IsError {
					t.Fatalf("off-manifest call %d ran: %+v", i, r.Content)
				}
			}
			if gate {
				return
			}
			if d := time.Since(start); d > 5*time.Second {
				t.Fatalf("the session waited %v", d)
			}
			if last := run.results[3]; last.IsError || target.connections() != 1 {
				t.Fatalf("manifest fetch: %+v, %d connections", last.Content, target.connections())
			}
			if after := gateTables(t, fx.d, fx.taskA.ID); after != before || !strings.HasPrefix(after, "requests=0 pins=0 ") {
				t.Fatalf("gate tables %s, before %s", after, before)
			}
			var stored int
			if err := fx.d.QueryRow(`SELECT count(*) FROM fetch_exchanges WHERE task_id=$1 AND status=200`, fx.taskA.ID).Scan(&stored); err != nil || stored != 1 {
				t.Fatalf("%d stored exchanges (err %v), want 1", stored, err)
			}
		})
	}
}

// TestFetchExchangeStoreRoundTrip: the database store keeps the target's bytes
// as bytes and reads the run's totals back.
func TestFetchExchangeStoreRoundTrip(t *testing.T) {
	fx := newExchangeFixture(t)
	hostile := []byte("HTTP/1.1 200 OK\r\nX: \x00\xff'; DROP TABLE findings; --\r\n")
	id := fx.exchange(t, fx.storeA, fx.taskA.ID, "app.example.test", 0)
	if err := fx.storeA.FinishFetchExchange(t.Context(), id, db.FetchExchangeResult{Status: 200, Headers: hostile, HeaderBytes: int64(len(hostile)), BodyLength: 5, BodyPrefix: []byte{0, 1, 2, 0xff, 0}}); err != nil {
		t.Fatal(err)
	}
	if err := fx.storeA.FinishFetchExchange(t.Context(), id, db.FetchExchangeResult{Status: 500}); err == nil {
		t.Fatal("an exchange was finished twice")
	}
	var headers, prefix []byte
	if err := fx.d.QueryRow(`SELECT response_headers, body_prefix FROM fetch_exchanges WHERE id=$1`, id).Scan(&headers, &prefix); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(headers, hostile) || !bytes.Equal(prefix, []byte{0, 1, 2, 0xff, 0}) {
		t.Fatalf("stored %q %v", headers, prefix)
	}
	fx.exchange(t, fx.storeA, fx.taskA.ID, "app.example.test", 0)
	totals, err := fx.storeA.FetchRunTotals(t.Context(), "r1")
	if err != nil || totals.Open < 1 || totals.Requests < 2 || totals.CaptureBytes < int64(len(hostile)+5) {
		t.Fatalf("totals %+v err %v", totals, err)
	}
	if _, err := fx.d.Exec(`INSERT INTO fetch_exchanges(run_id,task_id,at,listener,scheme,host,address,port,url,body_prefix) VALUES('r1',$1,now(),'l','http','h','10.0.0.5',80,'u',$2)`,
		fx.taskA.ID, make([]byte, captureBodyPrefix+1)); err == nil {
		t.Fatal("a body prefix over 64 KiB was stored")
	}
}

// TestFetchEvidenceOutlivesTaskAndArchive: deleting a task keeps its run's
// exchanges, so the totals read after a restart still count them, and a task
// with fetch exchanges is not archived (an archive deletes and renumbers its
// findings, which would drop their bindings).
func TestFetchEvidenceOutlivesTaskAndArchive(t *testing.T) {
	fx := newExchangeFixture(t)
	run := fmt.Sprintf("outlive-%d", fx.taskA.ID)
	for i := 0; i < 3; i++ {
		fx.exchangeIn(t, fx.storeA, run, fx.taskA.ID, "app.example.test", 200)
	}
	before, err := fx.storeA.FetchRunTotals(t.Context(), run)
	if err != nil || before.Requests != 3 {
		t.Fatalf("totals %+v err %v", before, err)
	}
	if _, err := fx.d.Exec(`UPDATE tasks SET status='done' WHERE id=$1`, fx.taskB.ID); err != nil {
		t.Fatal(err)
	}
	fx.exchange(t, fx.storeB, fx.taskB.ID, "app.example.test", 200)
	if _, err := fx.d.QueueTaskArchive(fx.taskB.ID); err != db.ErrTaskArchiveFetchEvidence {
		t.Fatalf("archiving a task with fetch evidence: %v", err)
	}
	if err := fx.d.DeleteTask(fx.taskA.ID); err != nil {
		t.Fatal(err)
	}
	after, err := fx.d.Exploration(0).FetchRunTotals(t.Context(), run)
	if err != nil || after != before {
		t.Fatalf("totals after deleting the task %+v, before %+v (err %v)", after, before, err)
	}
}

// rawFixture answers every connection with reply, once read.
func rawFixture(t *testing.T, reply string) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				r := bufio.NewReader(c)
				for {
					l, err := r.ReadString('\n')
					if err != nil || l == "\r\n" {
						break
					}
				}
				io.WriteString(c, reply)
			}()
		}
	}()
	return ln.Addr().(*net.TCPAddr).Port
}

// TestFetchHeaderCountHoldsToTheLimit: headers whose rebuilt size is larger
// than their wire size are counted at most at the header limit, so the total
// is never passed; a request that fails is charged the header reservation.
func TestFetchHeaderCountHoldsToTheLimit(t *testing.T) {
	short := "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n" + strings.Repeat("a:\r\n", 15000) + "\r\nx"
	port := rawFixture(t, short)
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", port}}})
	if out, isErr := fetchCall(t, f, fmt.Sprintf("http://app.example.test:%d/", port)); isErr {
		t.Fatalf("fetch: %.200s", out)
	}
	if _, used := f.counts(); used > maxFetchHeaderBytes+1 {
		t.Fatalf("counted %d bytes for one answer, over the header limit and its 1-byte body", used)
	}
	bad := rawFixture(t, "NOT HTTP\r\n\r\n")
	g := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", bad}}})
	if out, isErr := fetchCall(t, g, fmt.Sprintf("http://app.example.test:%d/", bad)); !isErr {
		t.Fatalf("a malformed answer succeeded: %q", out)
	}
	if _, used := g.counts(); used != maxFetchHeaderBytes {
		t.Fatalf("a failed request charged %d, want the header reservation %d", used, maxFetchHeaderBytes)
	}
	totals, _ := storeOf(g).FetchRunTotals(context.Background(), "r1")
	if totals.ResponseBytes != maxFetchHeaderBytes || totals.Open != 0 {
		t.Fatalf("stored totals %+v do not carry the charge", totals)
	}
}
