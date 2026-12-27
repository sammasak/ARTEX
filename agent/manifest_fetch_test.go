package agent

import (
	"bufio"
	"context"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Autumn-27/artex/db"
	"github.com/Autumn-27/artex/intercept"
	"github.com/Autumn-27/norma/harness"
	"github.com/Autumn-27/norma/llm"
	actool "github.com/Autumn-27/norma/tool"
)

// fixture is a plain TCP server that keeps every byte each connection sends
// and answers by path. It is the only thing the fetch may reach in these tests.
type fixture struct {
	t       *testing.T
	ln      net.Listener
	respond func(path string) fixtureReply

	mu          sync.Mutex
	conns       int
	raw         []string
	inFlight    int
	maxInFlight int
}

type fixtureReply struct {
	status  int
	headers map[string]string
	body    string
	stall   bool
}

func newFixture(t *testing.T, respond func(path string) fixtureReply) *fixture {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	f := &fixture{t: t, ln: ln, respond: respond}
	if f.respond == nil {
		f.respond = func(string) fixtureReply { return fixtureReply{status: 200, body: "fixture ok"} }
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func() {
				defer wg.Done()
				f.serve(c, stop)
			}()
		}
	}()
	t.Cleanup(func() {
		ln.Close()
		close(stop)
		wg.Wait()
	})
	return f
}

func (f *fixture) port() int { return f.ln.Addr().(*net.TCPAddr).Port }

func (f *fixture) serve(c net.Conn, stop chan struct{}) {
	defer c.Close()
	f.mu.Lock()
	f.conns++
	f.mu.Unlock()
	var log strings.Builder
	defer func() {
		f.mu.Lock()
		f.raw = append(f.raw, log.String())
		f.mu.Unlock()
	}()
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	r := bufio.NewReader(io.TeeReader(c, &log))
	line, err := r.ReadString('\n')
	if err != nil {
		return
	}
	for {
		h, err := r.ReadString('\n')
		if err != nil {
			return
		}
		if h == "\r\n" {
			break
		}
	}
	parts := strings.Fields(line)
	path := ""
	if len(parts) > 1 {
		path = parts[1]
	}
	// A request is in flight from its head's arrival until its answer is sent.
	f.mu.Lock()
	f.inFlight++
	f.maxInFlight = max(f.maxInFlight, f.inFlight)
	f.mu.Unlock()
	reply := f.respond(path)
	if reply.stall {
		select {
		case <-stop:
		case <-time.After(5 * time.Second):
		}
		f.mu.Lock()
		f.inFlight--
		f.mu.Unlock()
		return
	}
	var b strings.Builder
	fmt.Fprintf(&b, "HTTP/1.1 %d %s\r\nConnection: close\r\nContent-Length: %d\r\n", reply.status, http.StatusText(reply.status), len(reply.body))
	for k, v := range reply.headers {
		fmt.Fprintf(&b, "%s: %s\r\n", k, v)
	}
	b.WriteString("\r\n")
	b.WriteString(reply.body)
	f.mu.Lock()
	f.inFlight--
	f.mu.Unlock()
	if _, err := io.WriteString(c, b.String()); err != nil {
		return
	}
	// Keep reading until the client closes, so a body or a second request
	// sent on this connection is logged too.
	_, _ = io.Copy(io.Discard, r)
}

func (f *fixture) connections() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.conns
}

func (f *fixture) logs() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.raw...)
}

// gets counts the GET request lines in every byte the fixture received, once
// every accepted connection has closed and been logged.
func (f *fixture) gets() int {
	n := 0
	for _, l := range f.waitLogs(f.t, f.connections()) {
		n += strings.Count(l, "GET /")
	}
	return n
}

func (f *fixture) waitLogs(t *testing.T, n int) []string {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if l := f.logs(); len(l) >= n {
			return l
		}
		if time.Now().After(deadline) {
			t.Fatalf("fixture logged %d connections, want %d", len(f.logs()), n)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

type testTuple struct {
	scheme, name, address string
	port                  int
}

type testManifest struct {
	tuples   []testTuple
	fetchEnd time.Time
	model    string
	requests int
	bytes    int
	each     int
	inFlight int
	redirect int
	mode     string
	extra    string
	runID    string // "" is r1, "-" is empty
	capture  int    // 0 is 64 MiB, -1 is 0
}

func (m testManifest) json() string {
	var tuples []string
	for i, t := range m.tuples {
		tuples = append(tuples, fmt.Sprintf(`{"listener":"l%d","scheme":%q,"name":%q,"address":%q,"port":%d}`, i, t.scheme, t.name, t.address, t.port))
	}
	def := func(v, d int) int {
		if v == 0 {
			return d
		}
		return v
	}
	end := m.fetchEnd
	if end.IsZero() {
		end = time.Now().Add(time.Hour)
	}
	model := m.model
	if model == "" {
		model = "http://paddock.lan.test:11434"
	}
	mode := m.mode
	if mode == "" {
		mode = "read-only"
	}
	redirects := m.redirect
	if redirects == 0 {
		redirects = 5
	}
	runID := m.runID
	switch runID {
	case "":
		runID = "r1"
	case "-":
		runID = ""
	}
	capture := m.capture
	switch capture {
	case 0:
		capture = 64 << 20
	case -1:
		capture = 0
	}
	return fmt.Sprintf(`{"run_id":%q,"mode":%q,"operation":"GET","tuples":[%s],`+
		`"limits":{"requests":%d,"response_bytes":%d,"in_flight":%d,"response_bytes_each":%d,"redirects":%d,"capture_bytes":%d},`+
		`"fetch_end":%q,"model":{"endpoint":%q,"id":"qwen"},"package":"/nix/store/x-artex","settings_sha256":"00","firewall_sha256":"00"%s}`,
		runID, mode, strings.Join(tuples, ","), def(m.requests, 1000), def(m.bytes, 200<<20), def(m.inFlight, 1), def(m.each, 2<<20),
		redirects, capture, end.UTC().Format(time.RFC3339Nano), model, m.extra)
}

func writeManifest(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "manifest.json")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func mustFetcher(t *testing.T, m testManifest) *manifestFetcher {
	t.Helper()
	allowLoopbackTuples(t)
	f, err := loadManifestFetcher(writeManifest(t, m.json()), time.Now)
	if err != nil {
		t.Fatalf("load manifest: %v", err)
	}
	return f
}

// memExchanges is an exchange store in memory, keyed by run.
type memExchanges struct {
	mu       sync.Mutex
	rows     map[int64]*memExchange
	next     int64
	failNext bool
	seed     db.FetchTotals
}

type memExchange struct {
	ex  db.FetchExchange
	res *db.FetchExchangeResult
}

func newMemExchanges() *memExchanges { return &memExchanges{rows: map[int64]*memExchange{}} }

func (m *memExchanges) BeginFetchExchange(_ context.Context, ex db.FetchExchange) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failNext {
		return 0, fmt.Errorf("store down")
	}
	m.next++
	m.rows[m.next] = &memExchange{ex: ex}
	return m.next, nil
}

func (m *memExchanges) FinishFetchExchange(_ context.Context, id int64, r db.FetchExchangeResult) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	row, ok := m.rows[id]
	if !ok || row.res != nil {
		return fmt.Errorf("no open exchange %d", id)
	}
	row.res = &r
	return nil
}

func (m *memExchanges) FetchRunTotals(_ context.Context, runID string) (db.FetchTotals, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t := m.seed
	for _, r := range m.rows {
		if r.ex.RunID != runID {
			continue
		}
		t.Requests++
		if r.res == nil {
			t.Open++
			continue
		}
		t.ResponseBytes += r.res.HeaderBytes + r.res.BodyLength
		t.CaptureBytes += int64(len(r.res.Headers) + len(r.res.BodyPrefix))
	}
	return t, nil
}

func (m *memExchanges) list() []memExchange {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []memExchange
	for id := int64(1); id <= m.next; id++ {
		out = append(out, *m.rows[id])
	}
	return out
}

var testStores sync.Map // *manifestFetcher -> *memExchanges

func storeOf(f *manifestFetcher) *memExchanges {
	s, _ := testStores.LoadOrStore(f, newMemExchanges())
	return s.(*memExchanges)
}

func testTool(f *manifestFetcher) actool.CoreTool { return f.tool(storeOf(f), 1) }

// allowLoopbackTuples lets this test's fixtures on 127.0.0.1 be tuples.
func allowLoopbackTuples(t *testing.T) {
	t.Helper()
	restore := tupleAddressAllowed
	tupleAddressAllowed = func(a netip.Addr) bool { return a.IsLoopback() || publicTupleAddress(a) }
	t.Cleanup(func() { tupleAddressAllowed = restore })
}

func fetchCall(t *testing.T, f *manifestFetcher, rawURL string) (string, bool) {
	t.Helper()
	in, _ := json.Marshal(map[string]any{"url": rawURL})
	res, err := testTool(f).Call(context.Background(), in, &actool.ToolContext{})
	if err != nil {
		return err.Error(), true
	}
	return res.Flatten(), res.IsError
}

// noLookups makes every name lookup through the default resolver visible and
// fail, and sends the proxy environment to a listener that counts connections.
func noLookups(t *testing.T) (lookups *atomic.Int64, proxy *fixture) {
	t.Helper()
	lookups = &atomic.Int64{}
	old := net.DefaultResolver
	net.DefaultResolver = &net.Resolver{PreferGo: true, Dial: func(context.Context, string, string) (net.Conn, error) {
		lookups.Add(1)
		return nil, fmt.Errorf("no lookups in this test")
	}}
	t.Cleanup(func() { net.DefaultResolver = old })
	proxy = newFixture(t, nil)
	for _, v := range []string{"HTTP_PROXY", "HTTPS_PROXY", "http_proxy", "https_proxy", "ALL_PROXY"} {
		t.Setenv(v, fmt.Sprintf("http://127.0.0.1:%d", proxy.port()))
	}
	t.Setenv("NO_PROXY", "")
	return lookups, proxy
}

func TestFetchManifestInvalidOffersNoTool(t *testing.T) {
	allowLoopbackTuples(t)
	target := newFixture(t, nil)
	valid := testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}}}
	dir := t.TempDir()
	unreadable := filepath.Join(dir, "unreadable.json")
	if err := os.WriteFile(unreadable, []byte(valid.json()), 0o000); err != nil {
		t.Fatal(err)
	}
	if os.Geteuid() == 0 {
		// root reads a 0o000 file; a path below a file cannot be opened by anyone.
		unreadable = filepath.Join(unreadable, "manifest.json")
	}
	cases := []struct{ name, path string }{
		{"missing", filepath.Join(dir, "absent.json")},
		{"unreadable", unreadable},
		{"a directory", dir},
		{"malformed", writeManifest(t, `{"tuples":[`)},
		{"empty", writeManifest(t, ``)},
		{"zero tuples", writeManifest(t, testManifest{}.json())},
		{"unknown field", writeManifest(t, testManifest{tuples: valid.tuples, extra: `,"proxy":"http://x"`}.json())},
		{"plan-only", writeManifest(t, testManifest{tuples: valid.tuples, mode: "plan-only"}.json())},
		{"fetch end passed", writeManifest(t, testManifest{tuples: valid.tuples, fetchEnd: time.Now().Add(-time.Minute)}.json())},
		{"tuple is the model endpoint", writeManifest(t, testManifest{tuples: valid.tuples, model: fmt.Sprintf("http://app.example.test:%d", target.port())}.json())},
		{"tuple is the model endpoint with a trailing dot", writeManifest(t, testManifest{tuples: valid.tuples, model: "http://app.example.test.:11434"}.json())},
		{"model endpoint at a tuple address", writeManifest(t, testManifest{tuples: valid.tuples, model: fmt.Sprintf("http://127.0.0.1:%d", target.port())}.json())},
		{"model host is a short IPv4 form", writeManifest(t, testManifest{tuples: valid.tuples, model: fmt.Sprintf("http://127.1:%d", target.port())}.json())},
		{"model host is not a host name", writeManifest(t, testManifest{tuples: valid.tuples, model: "http://pad_dock.lan.test:11434"}.json())},
		{"model port with a leading zero", writeManifest(t, testManifest{tuples: valid.tuples, model: "http://paddock.lan.test:011434"}.json())},
		{"model endpoint with credentials", writeManifest(t, testManifest{tuples: valid.tuples, model: "http://u:p@paddock.lan.test:11434"}.json())},
		{"no run id", writeManifest(t, testManifest{tuples: valid.tuples, runID: "-"}.json())},
		{"run id with a space", writeManifest(t, testManifest{tuples: valid.tuples, runID: "r 1"}.json())},
		{"capture zero", writeManifest(t, testManifest{tuples: valid.tuples, capture: -1}.json())},
		{"capture over 64 MiB", writeManifest(t, testManifest{tuples: valid.tuples, capture: 64<<20 + 1}.json())},
		{"requests over 1000", writeManifest(t, testManifest{tuples: valid.tuples, requests: 1001}.json())},
		{"bytes over 200 MiB", writeManifest(t, testManifest{tuples: valid.tuples, bytes: 200<<20 + 1}.json())},
		{"each over 2 MiB", writeManifest(t, testManifest{tuples: valid.tuples, each: 2<<20 + 1}.json())},
		{"two in flight", writeManifest(t, testManifest{tuples: valid.tuples, inFlight: 2}.json())},
		{"six redirects", writeManifest(t, testManifest{tuples: valid.tuples, redirect: 6}.json())},
		{"name is an address", writeManifest(t, testManifest{tuples: []testTuple{{"http", "127.0.0.1", "127.0.0.1", target.port()}}}.json())},
		{"name not plain ASCII", writeManifest(t, testManifest{tuples: []testTuple{{"http", "äpp.example.test", "127.0.0.1", target.port()}}}.json())},
		{"name with a trailing dot", writeManifest(t, testManifest{tuples: []testTuple{{"http", "app.example.test.", "127.0.0.1", target.port()}}}.json())},
		{"address is a name", writeManifest(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "localhost", target.port()}}}.json())},
		{"port zero", writeManifest(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", 0}}}.json())},
		{"scheme ftp", writeManifest(t, testManifest{tuples: []testTuple{{"ftp", "app.example.test", "127.0.0.1", target.port()}}}.json())},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if f, err := loadManifestFetcher(c.path, time.Now); err == nil || f != nil {
				t.Fatalf("loaded %+v (err %v), want no fetcher", f, err)
			}
			t.Setenv(fetchManifestEnv, c.path)
			f := manifestFetcherFromEnv()
			if f != nil {
				t.Fatal("the environment's manifest loaded")
			}
			if res, err := f.call(context.Background(), newMemExchanges(), 1, target.url("/direct")); err != nil || !res.IsError {
				t.Fatalf("direct call on no manifest: %+v err %v, want refused", res, err)
			}
			restore := manifestFetch
			manifestFetch = f
			t.Cleanup(func() { manifestFetch = restore })
			got := workerSessionWithFetch(t, context.Background(), []string{target.url("/session")})
			if want := pinnedRows[roleWorker]; !slices.Equal(got.tools, want) {
				t.Fatalf("worker tools %v, want today's %v", got.tools, want)
			}
			if !got.results[0].IsError {
				t.Fatalf("WebFetch with no manifest ran: %+v", got.results[0])
			}
			if n := target.connections(); n != 0 {
				t.Fatalf("the target saw %d connections", n)
			}
		})
	}
	t.Run("unset", func(t *testing.T) {
		os.Unsetenv(fetchManifestEnv)
		if manifestFetcherFromEnv() != nil {
			t.Fatal("a fetcher with the variable unset")
		}
	})
}

func (f *fixture) url(path string) string {
	return fmt.Sprintf("http://app.example.test:%d%s", f.port(), path)
}

func TestFetchManifestLoadsAndSetsScopeTargets(t *testing.T) {
	allowLoopbackTuples(t)
	target := newFixture(t, nil)
	m := testManifest{tuples: []testTuple{
		{"http", "app.example.test", "127.0.0.1", target.port()},
		{"https", "App.Example.Test", "127.0.0.1", 8443},
	}}
	var got []int
	restore := setScopeTargets
	setScopeTargets = func(n int) { got = append(got, n) }
	t.Cleanup(func() { setScopeTargets = restore })
	t.Setenv(fetchManifestEnv, writeManifest(t, m.json()))
	f := manifestFetcherFromEnv()
	if f == nil {
		t.Fatal("no fetcher from a valid manifest")
	}
	if !slices.Equal(got, []int{2}) {
		t.Fatalf("SetScopeTargets calls %v, want [2]", got)
	}
	restoreFetch := manifestFetch
	manifestFetch = f
	t.Cleanup(func() { manifestFetch = restoreFetch })
	var fetch actool.CoreTool
	for _, role := range assessmentRoles {
		spec := role.spec(roleImpl(t, &atomic.Int64{}), t.TempDir())
		spec.exchanges, spec.taskID = newMemExchanges(), 1
		var names []string
		for _, tl := range assessmentToolList(spec, nil) {
			names = append(names, tl.Name())
			if spec.role == roleWorker && tl.Name() == "WebFetch" {
				fetch = tl
			}
		}
		want := pinnedRows[spec.role]
		if spec.role == roleWorker {
			want = append(slices.Clone(want), "WebFetch")
		}
		if !slices.Equal(names, want) && !(len(names) == 0 && len(want) == 0) {
			t.Errorf("%s: tools %v, want %v", role.name, names, want)
		}
	}
	if fetch == nil {
		t.Fatal("the worker has no WebFetch")
	}
	// A worker session with nowhere to store its exchanges gets no WebFetch.
	for _, spec := range []agentSession{
		{role: roleWorker, impl: roleImpl(t, &atomic.Int64{}), workBase: t.TempDir()},
		{role: roleWorker, impl: roleImpl(t, &atomic.Int64{}), workBase: t.TempDir(), exchanges: newMemExchanges()},
	} {
		for _, tl := range assessmentToolList(spec, nil) {
			if tl.Name() == "WebFetch" {
				t.Fatalf("WebFetch offered with exchanges %v task %d", spec.exchanges, spec.taskID)
			}
		}
	}
	in, _ := json.Marshal(map[string]any{"url": target.url("/ok")})
	res, err := fetch.Call(context.Background(), in, &actool.ToolContext{})
	if err != nil || res.IsError || !strings.Contains(res.Flatten(), "fixture ok") || target.connections() != 1 {
		t.Fatalf("the worker's WebFetch: %+v err %v, %d connections", res, err, target.connections())
	}
}

// TestFetchRefusesOffManifest: every destination that is not exactly a tuple
// is refused before any lookup or dial; the proxy environment is never used.
func TestFetchRefusesOffManifest(t *testing.T) {
	lookups, proxy := noLookups(t)
	target := newFixture(t, nil)
	other := newFixture(t, nil)
	model := newFixture(t, nil)
	f := mustFetcher(t, testManifest{
		tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}},
		model:  fmt.Sprintf("http://model.example.test:%d/v1", model.port()),
	})
	if out, isErr := fetchCall(t, f, target.url("/control")); isErr {
		t.Fatalf("control fetch refused: %s", out)
	}
	refused := []string{
		fmt.Sprintf("http://other.example.test:%d/", target.port()),
		fmt.Sprintf("http://grafana.example.test:%d/", target.port()),
		fmt.Sprintf("http://app.example.test:%d/", other.port()),
		"http://app.example.test/",
		fmt.Sprintf("https://app.example.test:%d/", target.port()),
		fmt.Sprintf("ftp://app.example.test:%d/", target.port()),
		"file:///etc/passwd",
		fmt.Sprintf("http://model.example.test:%d/v1/chat", model.port()),
		fmt.Sprintf("http://user:pass@app.example.test:%d/", target.port()),
		fmt.Sprintf("http://user@app.example.test:%d/", target.port()),
		fmt.Sprintf("http://127.0.0.1:%d/", target.port()),
		fmt.Sprintf("http://[::ffff:127.0.0.1]:%d/", target.port()),
		fmt.Sprintf("http://app.example.test.:%d/", target.port()),
		fmt.Sprintf("http://app.example.test:0%d/", target.port()),
		fmt.Sprintf("http://xn--pp-wka.example.test:%d/", target.port()),
		fmt.Sprintf("http://äpp.example.test:%d/", target.port()),
		fmt.Sprintf("http://app%%2eexample.test:%d/", target.port()),
		fmt.Sprintf("http://app.example.test:%d\\@other.example.test/", target.port()),
		fmt.Sprintf("http://app.example.test:%d /", target.port()),
		fmt.Sprintf("//app.example.test:%d/", target.port()),
		fmt.Sprintf("app.example.test:%d/", target.port()),
		"",
	}
	for _, u := range refused {
		out, isErr := fetchCall(t, f, u)
		if !isErr {
			t.Errorf("%q was fetched: %s", u, out)
		}
	}
	for _, u := range []string{
		fmt.Sprintf("http://model.example.test:%d/v1/chat", model.port()),
		fmt.Sprintf("http://MODEL.example.test.:%d/", target.port()),
	} {
		if out, _ := fetchCall(t, f, u); !strings.Contains(out, "model endpoint") {
			t.Errorf("%q not refused as the model endpoint: %s", u, out)
		}
	}
	if n := target.connections(); n != 1 {
		t.Errorf("target saw %d connections, want the control's 1", n)
	}
	for name, fx := range map[string]*fixture{"other port": other, "model": model, "proxy": proxy} {
		if n := fx.connections(); n != 0 {
			t.Errorf("%s saw %d connections", name, n)
		}
	}
	if n := lookups.Load(); n != 0 {
		t.Errorf("%d name lookups", n)
	}
	if reqs, _ := f.counts(); reqs != 1 {
		t.Errorf("tool counted %d requests, want 1", reqs)
	}
}

func redirectFixture(t *testing.T, to func(path string) string) *fixture {
	return newFixture(t, func(path string) fixtureReply {
		if strings.HasPrefix(path, "/go") {
			return fixtureReply{status: 302, headers: map[string]string{"Location": to(path)}}
		}
		return fixtureReply{status: 200, body: "landed " + path}
	})
}

func TestFetchRefusesRedirectOffManifest(t *testing.T) {
	lookups, proxy := noLookups(t)
	other := newFixture(t, nil)
	model := newFixture(t, nil)
	var next atomic.Value
	target := redirectFixture(t, func(string) string { return next.Load().(string) })
	f := mustFetcher(t, testManifest{
		tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}},
		model:  fmt.Sprintf("http://model.example.test:%d", model.port()),
	})
	next.Store("/landed")
	if out, isErr := fetchCall(t, f, target.url("/go")); isErr || !strings.Contains(out, "landed /landed") {
		t.Fatalf("control redirect on the manifest: %q (error %v)", out, isErr)
	}
	locations := []string{
		fmt.Sprintf("http://other.example.test:%d/", target.port()),
		fmt.Sprintf("http://app.example.test:%d/", other.port()),
		fmt.Sprintf("https://app.example.test:%d/", target.port()),
		fmt.Sprintf("http://model.example.test:%d/", model.port()),
		fmt.Sprintf("http://user:pass@app.example.test:%d/", target.port()),
		fmt.Sprintf("http://127.0.0.1:%d/", target.port()),
		fmt.Sprintf("//127.0.0.1:%d/", target.port()),
		fmt.Sprintf("//other.example.test:%d/", other.port()),
		"file:///etc/passwd",
	}
	for _, loc := range locations {
		next.Store(loc)
		out, isErr := fetchCall(t, f, target.url("/go"))
		if !isErr {
			t.Errorf("redirect to %q followed: %s", loc, out)
		}
	}
	// The control dials twice; each refused case dials only its first hop.
	if n := target.connections(); n != 2+len(locations) {
		t.Errorf("target saw %d connections, want %d", n, 2+len(locations))
	}
	if n := target.gets(); n != 2+len(locations) {
		t.Errorf("target saw %d GETs", n)
	}
	for name, fx := range map[string]*fixture{"other port": other, "model": model, "proxy": proxy} {
		if n := fx.connections(); n != 0 {
			t.Errorf("%s saw %d connections", name, n)
		}
	}
	if n := lookups.Load(); n != 0 {
		t.Errorf("%d name lookups", n)
	}
	if reqs, _ := f.counts(); reqs != target.gets() {
		t.Errorf("tool counted %d requests, the fixture %d", reqs, target.gets())
	}
}

func TestFetchFollowsAtMostFiveRedirects(t *testing.T) {
	target := redirectFixture(t, func(path string) string {
		n, _ := strconv.Atoi(strings.TrimPrefix(path, "/go"))
		if n <= 1 {
			return "/end"
		}
		return fmt.Sprintf("/go%d", n-1)
	})
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}}})
	if out, isErr := fetchCall(t, f, target.url("/go5")); isErr || !strings.Contains(out, "landed /end") {
		t.Fatalf("five redirects: %q (error %v)", out, isErr)
	}
	if n := target.gets(); n != 6 {
		t.Fatalf("five redirects took %d GETs, want 6", n)
	}
	if out, isErr := fetchCall(t, f, target.url("/go6")); !isErr {
		t.Fatalf("six redirects followed: %q", out)
	}
	if n := target.gets(); n != 12 {
		t.Fatalf("the sixth redirect was dialled: %d GETs, want 12", n)
	}
	if reqs, _ := f.counts(); reqs != target.gets() || reqs != target.connections() {
		t.Fatalf("tool counted %d, fixture %d GETs on %d connections", reqs, target.gets(), target.connections())
	}
}

// TestFetchDialsManifestAddressWithoutLookup: the name resolves (here: would
// resolve) elsewhere; the manifest's address is dialled and nothing is looked up.
func TestFetchDialsManifestAddressWithoutLookup(t *testing.T) {
	lookups, proxy := noLookups(t)
	target := newFixture(t, nil)
	// example.com has a public DNS answer that is not 127.0.0.1.
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "example.com", "127.0.0.1", target.port()}}})
	if out, isErr := fetchCall(t, f, fmt.Sprintf("http://EXAMPLE.com:%d/x", target.port())); isErr {
		t.Fatalf("fetch: %s", out)
	}
	if target.connections() != 1 || lookups.Load() != 0 || proxy.connections() != 0 {
		t.Fatalf("target %d connections, %d lookups, proxy %d", target.connections(), lookups.Load(), proxy.connections())
	}
	if l := target.waitLogs(t, 1)[0]; !strings.Contains(l, fmt.Sprintf("\r\nHost: example.com:%d\r\n", target.port())) {
		t.Fatalf("request %q", l)
	}
}

func TestFetchVerifiesTLSAgainstTupleName(t *testing.T) {
	lookups, _ := noLookups(t)
	var hits atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		io.WriteString(w, "tls ok "+r.Host)
	}))
	srv.StartTLS()
	t.Cleanup(srv.Close)
	port := srv.Listener.Addr().(*net.TCPAddr).Port
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	// The test certificate names example.com and 127.0.0.1, not other.example.test.
	f := mustFetcher(t, testManifest{tuples: []testTuple{
		{"https", "example.com", "127.0.0.1", port},
		{"https", "other.example.test", "127.0.0.1", port},
	}})
	f.roots = roots
	if out, isErr := fetchCall(t, f, fmt.Sprintf("https://example.com:%d/", port)); isErr || !strings.Contains(out, "tls ok example.com") {
		t.Fatalf("TLS fetch: %q (error %v)", out, isErr)
	}
	if out, isErr := fetchCall(t, f, fmt.Sprintf("https://other.example.test:%d/", port)); !isErr {
		t.Fatalf("a certificate not naming the tuple was accepted: %q", out)
	}
	f.roots = nil
	if out, isErr := fetchCall(t, f, fmt.Sprintf("https://example.com:%d/", port)); !isErr {
		t.Fatalf("a certificate outside the system roots was accepted: %q", out)
	}
	if hits.Load() != 1 || lookups.Load() != 0 {
		t.Fatalf("%d handled requests, %d lookups", hits.Load(), lookups.Load())
	}
}

func TestFetchRefusesAfterFetchEnd(t *testing.T) {
	target := newFixture(t, nil)
	end := time.Now().Add(time.Hour)
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}}, fetchEnd: end})
	if _, isErr := fetchCall(t, f, target.url("/before")); isErr {
		t.Fatal("refused before the fetch end")
	}
	f.now = func() time.Time { return end }
	if out, isErr := fetchCall(t, f, target.url("/at")); !isErr {
		t.Fatalf("fetched at the fetch end: %q", out)
	}
	f.now = func() time.Time { return end.Add(time.Second) }
	if out, isErr := fetchCall(t, f, target.url("/after")); !isErr {
		t.Fatalf("fetched after the fetch end: %q", out)
	}
	if n := target.connections(); n != 1 {
		t.Fatalf("target saw %d connections, want 1", n)
	}
}

// TestFetchRedirectAfterFetchEnd: the end is checked on every hop.
func TestFetchRedirectAfterFetchEnd(t *testing.T) {
	end := time.Now().Add(time.Hour)
	var past atomic.Bool
	target := redirectFixture(t, func(string) string {
		past.Store(true)
		return "/next"
	})
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}}, fetchEnd: end})
	f.now = func() time.Time {
		if past.Load() {
			return end
		}
		return time.Now()
	}
	if out, isErr := fetchCall(t, f, target.url("/go")); !isErr {
		t.Fatalf("followed a redirect past the fetch end: %q", out)
	}
	if n := target.gets(); n != 1 {
		t.Fatalf("%d GETs, want 1", n)
	}
}

func TestFetchRefusesCall1001(t *testing.T) {
	target := newFixture(t, nil)
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}}})
	for i := 1; i <= maxFetchRequests; i++ {
		if out, isErr := fetchCall(t, f, target.url("/n")); isErr {
			t.Fatalf("call %d refused: %s", i, out)
		}
	}
	if out, isErr := fetchCall(t, f, target.url("/n")); !isErr {
		t.Fatalf("call 1001 fetched: %q", out)
	}
	if n := target.connections(); n != maxFetchRequests {
		t.Fatalf("target saw %d connections, want %d", n, maxFetchRequests)
	}
	if reqs, _ := f.counts(); reqs != target.gets() {
		t.Fatalf("tool counted %d, fixture %d", reqs, target.gets())
	}
}

func TestFetchRefusesCallPastTotalBytes(t *testing.T) {
	target := newFixture(t, nil)
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}}})
	f.mu.Lock()
	f.bytes = maxFetchTotalBytes - maxFetchBytesEach - maxFetchHeaderBytes
	f.mu.Unlock()
	if out, isErr := fetchCall(t, f, target.url("/fits")); isErr {
		t.Fatalf("a call that fits the total refused: %s", out)
	}
	if _, used := f.counts(); used <= maxFetchTotalBytes-maxFetchBytesEach-maxFetchHeaderBytes {
		t.Fatalf("response bytes %d not counted", used)
	}
	if out, isErr := fetchCall(t, f, target.url("/over")); !isErr {
		t.Fatalf("the call that could pass 200 MiB fetched: %q", out)
	}
	if n := target.connections(); n != 1 {
		t.Fatalf("target saw %d connections, want 1", n)
	}
}

func TestFetchTruncatesBodyAtTwoMiB(t *testing.T) {
	big := strings.Repeat("a", maxFetchBytesEach+4096)
	target := newFixture(t, func(string) fixtureReply { return fixtureReply{status: 200, body: big} })
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}}})
	out, isErr := fetchCall(t, f, target.url("/big"))
	if isErr {
		t.Fatalf("fetch: %.200s", out)
	}
	if n := strings.Count(out, "a"); n > maxFetchBytesEach+64 || n < maxFetchBytesEach {
		t.Fatalf("result carries %d body bytes, want the 2 MiB limit", n)
	}
	if !strings.Contains(out, "truncated") {
		t.Fatal("no truncation note")
	}
	if _, used := f.counts(); used <= maxFetchBytesEach || used > maxFetchBytesEach+1024 {
		t.Fatalf("counted %d response bytes, want the %d body bytes plus the headers", used, maxFetchBytesEach)
	}
}

func TestFetchSendsNoAcceptEncodingAndKeepsCompressedBytes(t *testing.T) {
	target := newFixture(t, func(string) fixtureReply {
		return fixtureReply{status: 200, headers: map[string]string{"Content-Encoding": "gzip"}, body: "not really gzip"}
	})
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}}})
	out, isErr := fetchCall(t, f, target.url("/gz"))
	if isErr || !strings.Contains(out, "not really gzip") {
		t.Fatalf("fetch: %q (error %v)", out, isErr)
	}
	if l := target.waitLogs(t, 1)[0]; strings.Contains(strings.ToLower(l), "accept-encoding") {
		t.Fatalf("request asked for compression: %q", l)
	}
}

func TestFetchStopsAStalledServer(t *testing.T) {
	stalled := newFixture(t, func(string) fixtureReply { return fixtureReply{stall: true} })
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", stalled.port()}}})
	if f.callTimeout != 30*time.Second {
		t.Fatalf("call timeout %v, want 30s", f.callTimeout)
	}
	f.callTimeout = 200 * time.Millisecond
	start := time.Now()
	out, isErr := fetchCall(t, f, stalled.url("/stall"))
	if !isErr {
		t.Fatalf("a stalled call returned success: %q", out)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("the call took %v", d)
	}
	if stalled.connections() != 1 {
		t.Fatalf("%d connections", stalled.connections())
	}
	// With the 30 s timeout kept, the fetch end ends a call admitted just before it.
	g := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", stalled.port()}}, fetchEnd: time.Now().Add(300 * time.Millisecond)})
	start = time.Now()
	if out, isErr := fetchCall(t, g, stalled.url("/stall")); !isErr {
		t.Fatalf("a stalled call returned success: %q", out)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("the call ran %v past a fetch end 300 ms away", d)
	}
}

func TestFetchStopsAStalledBody(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		bufio.NewReader(c).ReadString('\n')
		io.WriteString(c, "HTTP/1.1 200 OK\r\nContent-Length: 100000\r\n\r\npartial")
		<-done
	}()
	port := ln.Addr().(*net.TCPAddr).Port
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", port}}})
	f.callTimeout = 200 * time.Millisecond
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		in, _ := json.Marshal(map[string]any{"url": fmt.Sprintf("http://app.example.test:%d/", port)})
		testTool(f).Call(context.Background(), in, &actool.ToolContext{})
	}()
	select {
	case <-ended:
	case <-time.After(3 * time.Second):
		t.Fatal("a stalled body held the call past 3 s")
	}
}

func TestFetchEndsTupleAfterFiveThrottles(t *testing.T) {
	var n atomic.Int64
	target := newFixture(t, func(path string) fixtureReply {
		if path == "/busy" {
			if n.Add(1)%2 == 0 {
				return fixtureReply{status: 503}
			}
			return fixtureReply{status: 429}
		}
		return fixtureReply{status: 200, body: "fine"}
	})
	f := mustFetcher(t, testManifest{tuples: []testTuple{
		{"http", "app.example.test", "127.0.0.1", target.port()},
		{"http", "api.example.test", "127.0.0.1", target.port()},
	}})
	app := target.url
	for i := 0; i < 4; i++ {
		fetchCall(t, f, app("/busy"))
	}
	if out, isErr := fetchCall(t, f, app("/ok")); isErr {
		t.Fatalf("a 200 after four throttles: %s", out)
	}
	// The 200 reset the streak: five more throttles are all dialled.
	for i := 0; i < throttleStreakLimit; i++ {
		before := target.connections()
		fetchCall(t, f, app("/busy"))
		if target.connections() != before+1 {
			t.Fatalf("throttle %d after the reset was not dialled", i+1)
		}
	}
	before := target.connections()
	if out, isErr := fetchCall(t, f, app("/ok")); !isErr {
		t.Fatalf("sixth call after five throttles fetched: %q", out)
	}
	if target.connections() != before {
		t.Fatal("the ended tuple was dialled")
	}
	if out, isErr := fetchCall(t, f, fmt.Sprintf("http://api.example.test:%d/ok", target.port())); isErr || !strings.Contains(out, "fine") {
		t.Fatalf("another tuple: %q (error %v)", out, isErr)
	}
}

// TestFetchSendsOnlyFixedGet: whatever URL the model writes, the wire carries
// one GET with the fixed headers, no body, no Authorization and no Cookie.
func TestFetchSendsOnlyFixedGet(t *testing.T) {
	target := newFixture(t, func(path string) fixtureReply {
		if strings.HasPrefix(path, "/go") {
			return fixtureReply{status: 307, headers: map[string]string{"Location": "/after?Authorization=Basic%20eA", "Set-Cookie": "s=1"}}
		}
		return fixtureReply{status: 200, headers: map[string]string{"Set-Cookie": "s=2"}, body: "ok"}
	})
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}}})
	urls := []string{
		target.url("/"),
		target.url("/p?Authorization=Bearer%20x&cookie=y"),
		target.url("/go"),
		target.url("/%0d%0aAuthorization:%20x"),
		target.url("/p#frag"),
		target.url("/go?again"),
	}
	for _, u := range urls {
		if out, isErr := fetchCall(t, f, u); isErr {
			t.Fatalf("%s: %s", u, out)
		}
	}
	logs := target.waitLogs(t, 8)
	if len(logs) != 8 {
		t.Fatalf("%d connections, want 8 (two redirects)", len(logs))
	}
	host := fmt.Sprintf("app.example.test:%d", target.port())
	for _, l := range logs {
		head, rest, ok := strings.Cut(l, "\r\n\r\n")
		if !ok || rest != "" {
			t.Fatalf("request %q: a body or a second request follows the head", l)
		}
		lines := strings.Split(head, "\r\n")
		if !strings.HasPrefix(lines[0], "GET /") || !strings.HasSuffix(lines[0], " HTTP/1.1") || strings.Contains(lines[0], "#") {
			t.Fatalf("request line %q", lines[0])
		}
		got := map[string]string{}
		for _, h := range lines[1:] {
			k, v, _ := strings.Cut(h, ": ")
			if _, dup := got[k]; dup {
				t.Fatalf("header %s twice in %q", k, l)
			}
			got[k] = v
		}
		want := map[string]string{"Host": host, "User-Agent": fetchUserAgent, "Accept": "*/*", "Connection": "close"}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("headers %v, want exactly %v", got, want)
		}
	}
	if reqs, _ := f.counts(); reqs != target.gets() || reqs != 8 {
		t.Fatalf("tool counted %d, fixture %d GETs", reqs, target.gets())
	}
}

// TestFetchCountMatchesFixtureUnderFailures: refusals, redirects, throttles and
// a reset connection, and the tool's counter equals the fixture's.
func TestFetchCountMatchesFixtureUnderFailures(t *testing.T) {
	target := newFixture(t, func(path string) fixtureReply {
		switch {
		case path == "/go":
			return fixtureReply{status: 301, headers: map[string]string{"Location": "/two"}}
		case path == "/two":
			return fixtureReply{status: 302, headers: map[string]string{"Location": "http://other.example.test/"}}
		case path == "/busy":
			return fixtureReply{status: 503}
		case path == "/bad":
			return fixtureReply{status: 200, headers: map[string]string{"Content-Length": "x"}}
		}
		return fixtureReply{status: 404}
	})
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}}})
	for _, p := range []string{"/go", "/busy", "/bad", "/missing", "/go"} {
		fetchCall(t, f, target.url(p))
	}
	fetchCall(t, f, "http://other.example.test/")
	target.waitLogs(t, target.connections())
	if reqs, _ := f.counts(); reqs != target.gets() || reqs != target.connections() || reqs != 7 {
		t.Fatalf("tool counted %d, fixture %d GETs on %d connections, want 7", reqs, target.gets(), target.connections())
	}
}

func TestFetchOneInFlight(t *testing.T) {
	target := newFixture(t, func(string) fixtureReply {
		time.Sleep(150 * time.Millisecond)
		return fixtureReply{status: 200, body: "slow"}
	})
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}}})
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if out, isErr := fetchCall(t, f, target.url("/slow")); isErr {
				t.Errorf("concurrent call: %s", out)
			}
		}()
	}
	wg.Wait()
	target.mu.Lock()
	defer target.mu.Unlock()
	if target.maxInFlight != 1 || target.conns != 3 {
		t.Fatalf("%d connections, at most %d at once, want 3 and 1", target.conns, target.maxInFlight)
	}
}

type workerFetchRun struct {
	tools   []string
	results []llm.ContentBlock
}

// workerSessionWithFetch runs a worker session whose model calls WebFetch once
// per URL, through the session constructor every worker uses.
func workerSessionWithFetch(t *testing.T, ctx context.Context, urls []string) workerFetchRun {
	return workerSessionWithFetchOn(t, ctx, urls, newMemExchanges(), 1, nil)
}

func workerSessionWithFetchOn(t *testing.T, ctx context.Context, urls []string, store exchangeStore, taskID int64, hooks harness.HookRunner) workerFetchRun {
	t.Helper()
	base, runDir := newRunDir(t)
	var calls atomic.Int64
	impl := roleImpl(t, &calls)
	var uses []llm.ContentBlock
	for i, u := range urls {
		in, _ := json.Marshal(map[string]any{"url": u})
		uses = append(uses, llm.ContentBlock{Type: llm.BlockToolUse, ID: fmt.Sprintf("f%d", i), Name: "WebFetch", Input: in})
	}
	model := &scriptedModel{uses: uses}
	opts := stockLikeOptions(model, impl, runDir)
	opts.Hooks = hooks
	if err := sessionRun(ctx, agentSession{role: roleWorker, impl: impl, workBase: base, exchanges: store, taskID: taskID}, opts); err != nil {
		t.Fatal(err)
	}
	if n := calls.Load(); n != 0 {
		t.Fatalf("%d calls reached a stock tool", n)
	}
	if len(model.results) != len(urls) {
		t.Fatalf("%d results for %d calls", len(model.results), len(urls))
	}
	return workerFetchRun{tools: model.toolNames[0], results: model.results}
}

// TestWorkerFetchRefusesOffManifestWithGateOffAndOn: the fetch's check reads the
// manifest only. With the task's target gate off (the shipped state) and forced
// on, off-manifest calls are refused undialled and the manifest call runs.
func TestWorkerFetchRefusesOffManifestWithGateOffAndOn(t *testing.T) {
	for _, gate := range []bool{false, true} {
		t.Run(fmt.Sprintf("gate=%v", gate), func(t *testing.T) {
			lookups, proxy := noLookups(t)
			target := newFixture(t, nil)
			other := newFixture(t, nil)
			f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}}})
			restore := manifestFetch
			manifestFetch = f
			t.Cleanup(func() { manifestFetch = restore })
			ctx := intercept.WithTargetScope(context.Background(), intercept.TargetScope{
				TaskID: "1", Enabled: func() bool { return gate }, WaitBound: time.Hour,
			})
			start := time.Now()
			run := workerSessionWithFetch(t, ctx, []string{
				fmt.Sprintf("http://other.example.test:%d/", other.port()),
				fmt.Sprintf("http://app.example.test:%d/", other.port()),
				fmt.Sprintf("http://127.0.0.1:%d/", other.port()),
				fmt.Sprintf("http://u:p@app.example.test:%d/", target.port()),
				target.url("/in-scope"),
			})
			if time.Since(start) > 10*time.Second {
				t.Fatal("the manifest fetch waited")
			}
			if !slices.Contains(run.tools, "WebFetch") {
				t.Fatalf("worker tools %v lack WebFetch", run.tools)
			}
			for i, r := range run.results {
				last := i == len(run.results)-1
				if r.IsError == last {
					t.Fatalf("result %d: error=%v %+v", i, r.IsError, r.Content)
				}
			}
			if other.connections() != 0 || proxy.connections() != 0 || lookups.Load() != 0 {
				t.Fatalf("off-manifest reached: other %d, proxy %d, lookups %d", other.connections(), proxy.connections(), lookups.Load())
			}
			if target.connections() != 1 {
				t.Fatalf("target %d connections, want 1", target.connections())
			}
		})
	}
}

func TestFetchToolKeepsNameAndParameters(t *testing.T) {
	target := newFixture(t, nil)
	f := mustFetcher(t, testManifest{tuples: []testTuple{{"http", "app.example.test", "127.0.0.1", target.port()}}})
	tl := testTool(f)
	if tl.Name() != "WebFetch" {
		t.Fatalf("name %q", tl.Name())
	}
	props, _ := tl.InputSchema()["properties"].(map[string]any)
	var keys []string
	for k := range props {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	if !slices.Equal(keys, []string{"extract", "url"}) {
		t.Fatalf("parameters %v", keys)
	}
	if _, err := url.Parse(target.url("/")); err != nil {
		t.Fatal(err)
	}
}
