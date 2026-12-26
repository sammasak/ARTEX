package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/Autumn-27/artex/db"
	"github.com/Autumn-27/artex/homelabmetrics"
)

const (
	edgeHeader  = "X-Authentik-Username"
	edgePeer    = "10.234.0.1:40000"
	edgeInside  = "10.234.0.2:40000"
	edgeAllowed = "edge-canary-owner"
	edgeOther   = "edge-canary-coordinator"
	edgeUnknown = "edge-canary-stranger"
)

type lockedLog struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func testEdgeIdentity(t *testing.T, users string) *EdgeIdentity {
	t.Helper()
	e, err := parseEdgeIdentity(edgeHeader, "10.234.0.1", users)
	if err != nil {
		t.Fatal(err)
	}
	return e
}

// edgeServer starts a real server on the test database, with no password set,
// edge identity set to e (nil is off) and the standard log captured.
func edgeServer(t *testing.T, e *EdgeIdentity, opts ...Option) (*Server, *lockedLog) {
	t.Helper()
	m, err := NewManager(t.TempDir(), "")
	if err != nil {
		db.SkipPGUnavailable(t, err)
	}
	t.Cleanup(func() { m.Close() })
	clearPassword := func() {
		if _, err := m.pg.Exec(`DELETE FROM settings WHERE key=$1 OR key=$2`, authPassKey, authPwdVersionKey); err != nil {
			t.Fatal(err)
		}
	}
	clearPassword()
	t.Cleanup(clearPassword)
	logs := &lockedLog{}
	prev := log.Writer()
	log.SetOutput(io.MultiWriter(prev, logs))
	t.Cleanup(func() { log.SetOutput(prev) })
	ctx, cancel := context.WithCancel(context.Background())
	s := New(ctx, m, t.TempDir(), t.TempDir(), t.TempDir(), append(opts, WithEdgeIdentity(e))...)
	t.Cleanup(func() { stopTestServer(t, s, cancel) })
	return s, logs
}

func edgeStatus(s *Server, remote string, hdr http.Header) *httptest.ResponseRecorder {
	r := httptest.NewRequest("GET", "/api/auth/status", nil)
	r.RemoteAddr = remote
	for k, v := range hdr {
		r.Header[k] = v
	}
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	return w
}

func asUser(name string, extra ...string) http.Header {
	h := http.Header{}
	h.Add(edgeHeader, name)
	for i := 0; i+1 < len(extra); i += 2 {
		h.Add(extra[i], extra[i+1])
	}
	return h
}

type statusBody struct {
	Initialized *bool  `json:"initialized"`
	Token       string `json:"token"`
}

func decodeStatus(t *testing.T, w *httptest.ResponseRecorder) statusBody {
	t.Helper()
	var b statusBody
	if err := json.Unmarshal(w.Body.Bytes(), &b); err != nil {
		t.Fatalf("status body %q: %v", w.Body.String(), err)
	}
	return b
}

// assertStock requires got to be the stock answer to the same peer with no
// identity header: 200, initialized false (no password), no token.
func assertStock(t *testing.T, s *Server, remote string, got *httptest.ResponseRecorder) {
	t.Helper()
	want := edgeStatus(s, remote, nil)
	if got.Code != want.Code || got.Body.String() != want.Body.String() {
		t.Fatalf("from %s: status=%d body=%s, want the stock answer status=%d body=%s", remote, got.Code, got.Body.String(), want.Code, want.Body.String())
	}
	if b := decodeStatus(t, got); got.Code != 200 || b.Token != "" || b.Initialized == nil || *b.Initialized {
		t.Fatalf("from %s: stock answer is status=%d body=%s, want 200 initialized:false without a token", remote, got.Code, got.Body.String())
	}
}

func TestEdgeIdentitySignsInAllowedUserFromAllowedPeer(t *testing.T) {
	s, _ := edgeServer(t, testEdgeIdentity(t, edgeAllowed+", "+edgeOther))
	for _, user := range []string{edgeAllowed, edgeOther} {
		w := edgeStatus(s, edgePeer, asUser(user))
		b := decodeStatus(t, w)
		if w.Code != 200 || b.Token == "" || b.Initialized == nil || !*b.Initialized {
			t.Fatalf("%s from the edge peer: status=%d body=%s, want 200 initialized:true with a token", user, w.Code, w.Body.String())
		}
		if cc := w.Header().Get("Cache-Control"); cc != "no-store" {
			t.Fatalf("Cache-Control=%q want no-store on a response carrying a session", cc)
		}
		if !s.sessionOK(b.Token) || jwtSubject(b.Token, s.jwtKey) != "ARTEX" {
			t.Fatal("the issued token is not a normal ARTEX session")
		}
		r := httptest.NewRequest("GET", "/api/tasks", nil)
		r.RemoteAddr = "192.0.2.9:1"
		r.Header.Set("Authorization", "Bearer "+b.Token)
		rec := httptest.NewRecorder()
		s.Handler().ServeHTTP(rec, r)
		if rec.Code == 401 {
			t.Fatalf("the issued token is refused on an authenticated route: %s", rec.Body.String())
		}
	}
}

func TestEdgeIdentityIgnoresHeaderFromOtherPeer(t *testing.T) {
	s, _ := edgeServer(t, testEdgeIdentity(t, edgeAllowed))
	for _, remote := range []string{edgeInside, "192.168.10.110:443", "127.0.0.1:5000", "[::ffff:10.234.0.3]:1", "[fe80::1]:1"} {
		assertStock(t, s, remote, edgeStatus(s, remote, asUser(edgeAllowed)))
	}
}

func TestEdgeIdentityRefusesUnlistedUser(t *testing.T) {
	s, _ := edgeServer(t, testEdgeIdentity(t, edgeAllowed))
	twice := asUser(edgeAllowed)
	twice.Add(edgeHeader, edgeAllowed)
	for name, hdr := range map[string]http.Header{
		"unlisted":  asUser(edgeUnknown),
		"case":      asUser(strings.ToUpper(edgeAllowed)),
		"padded":    asUser(" " + edgeAllowed),
		"empty":     asUser(""),
		"two lines": twice,
	} {
		w := edgeStatus(s, edgePeer, hdr)
		if w.Code != 403 || strings.Contains(w.Body.String(), "token") {
			t.Fatalf("%s: status=%d body=%s, want 403 without a token", name, w.Code, w.Body.String())
		}
	}
	empty, _ := edgeServer(t, testEdgeIdentity(t, " , "))
	if w := edgeStatus(empty, edgePeer, asUser(edgeAllowed)); w.Code != 403 || strings.Contains(w.Body.String(), "token") {
		t.Fatalf("empty user list: status=%d body=%s, want 403 without a token", w.Code, w.Body.String())
	}
}

func TestEdgeIdentityWithoutHeaderIsStock(t *testing.T) {
	on, _ := edgeServer(t, testEdgeIdentity(t, edgeAllowed))
	off, _ := edgeServer(t, nil)
	got := edgeStatus(on, edgePeer, http.Header{"X-Authentik-Groups": {"admins"}})
	assertStock(t, on, edgePeer, got)
	if want := edgeStatus(off, edgePeer, nil); got.Code != want.Code || got.Body.String() != want.Body.String() {
		t.Fatalf("no header: status=%d body=%s, feature off answers status=%d body=%s", got.Code, got.Body.String(), want.Code, want.Body.String())
	}
}

func TestEdgeIdentityOffIgnoresHeader(t *testing.T) {
	s, logs := edgeServer(t, nil)
	assertStock(t, s, edgePeer, edgeStatus(s, edgePeer, asUser(edgeAllowed)))
	if s.setupToken == "" || !strings.Contains(logs.String(), "Setup token for the /setup page") {
		t.Fatal("feature off: no setup token was issued while no password is set; stock issues one")
	}
}

func TestEdgeIdentityIgnoresForwardedFor(t *testing.T) {
	inside, _ := netip.ParsePrefix("10.234.0.2/32")
	s, _ := edgeServer(t, testEdgeIdentity(t, edgeAllowed), WithTrustedProxies([]netip.Prefix{inside}))
	hdr := asUser(edgeAllowed,
		"X-Forwarded-For", "10.234.0.1",
		"X-Real-Ip", "10.234.0.1",
		"Forwarded", "for=10.234.0.1",
		"True-Client-Ip", "10.234.0.1")
	assertStock(t, s, edgeInside, edgeStatus(s, edgeInside, hdr))
}

func TestEdgeIdentityIssuesNoSetupToken(t *testing.T) {
	s, logs := edgeServer(t, testEdgeIdentity(t, edgeAllowed))
	if s.setupToken != "" || strings.Contains(logs.String(), "Setup token") {
		t.Fatal("edge identity on: a setup token was issued")
	}
	r := httptest.NewRequest("POST", "/api/auth/init", strings.NewReader(`{"password":"correct horse battery","setup_token":""}`))
	r.RemoteAddr = edgePeer
	r.Header.Set(edgeHeader, edgeAllowed)
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, r)
	if w.Code != 403 || strings.Contains(w.Body.String(), "token\"") {
		t.Fatalf("POST /api/auth/init with edge identity on: status=%d body=%s, want 403 without a token", w.Code, w.Body.String())
	}
}

func TestEdgeIdentityLeavesLoginLimiterAlone(t *testing.T) {
	s, _ := edgeServer(t, testEdgeIdentity(t, edgeAllowed))
	for i := 0; i < 3*loginMaxAttempts; i++ {
		for _, hdr := range []http.Header{asUser(edgeAllowed), asUser(edgeUnknown), nil} {
			edgeStatus(s, edgePeer, hdr)
		}
	}
	for name, l := range map[string]*loginLimiter{"login": s.loginLimit, "change-password": s.pwdLimit} {
		l.mu.Lock()
		n := len(l.entries)
		l.mu.Unlock()
		if n != 0 {
			t.Fatalf("%s limiter holds %d entries after edge sign-ins; the edge path must not count against it", name, n)
		}
	}
}

func TestEdgeIdentityLogsNoIdentity(t *testing.T) {
	t.Setenv(homelabmetrics.AddrEnv, "127.0.0.1:0")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	addr, err := homelabmetrics.Start(ctx, "test", nil)
	if err != nil || addr == nil {
		t.Fatalf("metrics listener: %v", err)
	}
	s, logs := edgeServer(t, testEdgeIdentity(t, edgeAllowed))
	var tokens []string
	for _, remote := range []string{edgePeer, edgeInside} {
		for _, user := range []string{edgeAllowed, edgeUnknown} {
			if b := decodeStatus(t, edgeStatus(s, remote, asUser(user))); b.Token != "" {
				tokens = append(tokens, b.Token)
			}
		}
	}
	if len(tokens) != 1 {
		t.Fatalf("%d tokens issued, want 1", len(tokens))
	}
	resp, err := http.Get("http://" + addr.String() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if resp.StatusCode != 200 || len(body) == 0 {
		t.Fatalf("metrics scrape: status=%d", resp.StatusCode)
	}
	for _, secret := range append([]string{edgeAllowed, edgeUnknown}, tokens...) {
		if strings.Contains(logs.String(), secret) {
			t.Fatalf("a log line carries a username or token: %q", secret)
		}
		if bytes.Contains(body, []byte(secret)) {
			t.Fatalf("a metric carries a username or token: %q", secret)
		}
	}
}

func TestEdgeIdentitySettings(t *testing.T) {
	set := func(vals map[string]string) {
		for _, k := range []string{EdgeHeaderEnv, EdgePeersEnv, EdgeUsersEnv} {
			t.Setenv(k, "")
			if v, ok := vals[k]; ok {
				os.Setenv(k, v)
			} else {
				os.Unsetenv(k)
			}
		}
	}
	all := map[string]string{EdgeHeaderEnv: edgeHeader, EdgePeersEnv: "10.234.0.1", EdgeUsersEnv: edgeAllowed}
	for _, missing := range []string{"", EdgeHeaderEnv, EdgePeersEnv, EdgeUsersEnv} {
		vals := map[string]string{}
		for k, v := range all {
			if k != missing {
				vals[k] = v
			}
		}
		if missing == "" {
			vals = map[string]string{}
		}
		set(vals)
		if e, err := EdgeIdentityFromEnv(); e != nil || err != nil {
			t.Fatalf("missing %q: got %v, %v, want off", missing, e, err)
		}
	}
	set(all)
	if e, err := EdgeIdentityFromEnv(); e == nil || err != nil || e.header != edgeHeader {
		t.Fatalf("all set: got %v, %v, want on", e, err)
	}
	for name, bad := range map[string]map[string]string{
		"empty header": {EdgeHeaderEnv: " "},
		"bad header":   {EdgeHeaderEnv: "X Authentik"},
		"empty peers":  {EdgePeersEnv: ""},
		"bad peer":     {EdgePeersEnv: "edge.lan"},
	} {
		vals := map[string]string{}
		for k, v := range all {
			vals[k] = v
		}
		for k, v := range bad {
			vals[k] = v
		}
		set(vals)
		if e, err := EdgeIdentityFromEnv(); e != nil || err == nil {
			t.Fatalf("%s: got %v, %v, want an error", name, e, err)
		}
	}
	set(map[string]string{EdgeHeaderEnv: edgeHeader, EdgePeersEnv: "10.234.0.1", EdgeUsersEnv: ""})
	e, err := EdgeIdentityFromEnv()
	if e == nil || err != nil || len(e.users) != 0 {
		t.Fatalf("empty user list: got %v, %v, want on with no user", e, err)
	}
}
