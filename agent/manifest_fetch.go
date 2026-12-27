package agent

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Autumn-27/artex/homelabmetrics"
	"github.com/Autumn-27/norma/permission"
	actool "github.com/Autumn-27/norma/tool"
)

// Assessment build: the worker's one network tool. It reaches only the tuples
// of the manifest named by fetchManifestEnv, read once at process start, and is
// the one refusal point: it reads the manifest only, never the target gate's
// state, pins or exemptions. With no valid manifest no role gets it.

const fetchManifestEnv = "ARTEX_FETCH_MANIFEST"

const (
	maxFetchRequests       = 1000
	maxFetchTotalBytes     = 200 << 20
	maxFetchBytesEach      = 2 << 20
	maxFetchRedirects      = 5
	maxCaptureBytes        = 64 << 20
	fetchCallTimeout       = 30 * time.Second
	throttleStreakLimit    = 5
	maxFetchHeaderBytes    = 64 << 10
	maxFetchURLBytes       = 8 << 10
	fetchUserAgent         = "artex-fetch/1"
	maxManifestFileBytes   = 1 << 20
	maxManifestTupleNumber = 4096
)

type manifestTupleFile struct {
	Listener string `json:"listener"`
	Scheme   string `json:"scheme"`
	Name     string `json:"name"`
	Address  string `json:"address"`
	Port     int    `json:"port"`
}

type manifestFile struct {
	RunID     string              `json:"run_id"`
	Mode      string              `json:"mode"`
	Operation string              `json:"operation"`
	Tuples    []manifestTupleFile `json:"tuples"`
	Limits    struct {
		Requests          int64 `json:"requests"`
		ResponseBytes     int64 `json:"response_bytes"`
		InFlight          int64 `json:"in_flight"`
		ResponseBytesEach int64 `json:"response_bytes_each"`
		Redirects         int64 `json:"redirects"`
		CaptureBytes      int64 `json:"capture_bytes"`
	} `json:"limits"`
	FetchEnd string `json:"fetch_end"`
	Model    struct {
		Endpoint string `json:"endpoint"`
		ID       string `json:"id"`
	} `json:"model"`
	Package        string `json:"package"`
	SettingsSHA256 string `json:"settings_sha256"`
	FirewallSHA256 string `json:"firewall_sha256"`
}

type fetchTuple struct {
	scheme string
	name   string
	addr   netip.Addr
	port   uint16
}

func (t fetchTuple) key() string { return t.scheme + "://" + t.name + ":" + strconv.Itoa(int(t.port)) }

// hostPort is the authority the HTTP transport hands the dialer for this tuple.
func (t fetchTuple) hostPort() string { return net.JoinHostPort(t.name, strconv.Itoa(int(t.port))) }

// manifestFetcher holds a validated manifest and the run's totals. A nil
// fetcher refuses every call.
type manifestFetcher struct {
	tuples      map[string]fetchTuple
	modelHost   string
	modelAddr   netip.AddrPort
	fetchEnd    time.Time
	requestCap  int
	bytesCap    int64
	eachCap     int64
	redirectCap int

	now         func() time.Time
	callTimeout time.Duration
	roots       *x509.CertPool // nil: the system roots
	slot        chan struct{}
	built       actool.CoreTool

	mu       sync.Mutex
	requests int
	bytes    int64
	streak   map[string]int
}

// manifestFetch is the process's fetcher, from the manifest named by the
// environment at start; nil when there is none or it is invalid.
var manifestFetch = manifestFetcherFromEnv()

var setScopeTargets = homelabmetrics.SetScopeTargets

func manifestFetcherFromEnv() *manifestFetcher {
	path := os.Getenv(fetchManifestEnv)
	if path == "" {
		return nil
	}
	f, err := loadManifestFetcher(path, time.Now)
	if err != nil {
		log.Printf("[fetch] %s names no valid manifest, no role gets WebFetch: %v", fetchManifestEnv, err)
		return nil
	}
	setScopeTargets(len(f.tuples))
	return f
}

func loadManifestFetcher(path string, now func() time.Time) (*manifestFetcher, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, errors.New("unreadable")
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, maxManifestFileBytes+1))
	if err != nil || len(raw) > maxManifestFileBytes {
		return nil, errors.New("unreadable or too large")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var m manifestFile
	if err := dec.Decode(&m); err != nil {
		return nil, errors.New("malformed")
	}
	if dec.More() {
		return nil, errors.New("malformed: trailing data")
	}
	return newManifestFetcher(m, now)
}

func newManifestFetcher(m manifestFile, now func() time.Time) (*manifestFetcher, error) {
	if m.Operation != "GET" {
		return nil, errors.New("operation is not GET")
	}
	if m.Mode != "read-only" {
		return nil, errors.New("mode is not read-only")
	}
	if len(m.Tuples) == 0 || len(m.Tuples) > maxManifestTupleNumber {
		return nil, errors.New("no tuples, or too many")
	}
	l := m.Limits
	switch {
	case l.Requests < 1 || l.Requests > maxFetchRequests,
		l.ResponseBytes < 1 || l.ResponseBytes > maxFetchTotalBytes,
		l.InFlight != 1,
		l.ResponseBytesEach < 1 || l.ResponseBytesEach > maxFetchBytesEach,
		l.Redirects < 0 || l.Redirects > maxFetchRedirects,
		l.CaptureBytes < 0 || l.CaptureBytes > maxCaptureBytes:
		return nil, errors.New("limits outside the hard bounds")
	}
	end, err := time.Parse(time.RFC3339, m.FetchEnd)
	if err != nil || !now().Before(end) {
		return nil, errors.New("fetch end missing or passed")
	}
	model, err := url.Parse(m.Model.Endpoint)
	if err != nil || (model.Scheme != "http" && model.Scheme != "https") || model.Hostname() == "" {
		return nil, errors.New("model endpoint is not an http(s) URL")
	}
	modelHost := strings.TrimSuffix(strings.ToLower(model.Hostname()), ".")
	var modelAddr netip.AddrPort
	if a, err := netip.ParseAddr(modelHost); err == nil {
		if p, ok := effectivePort(model.Scheme, model.Port()); ok {
			modelAddr = netip.AddrPortFrom(a.Unmap(), p)
		}
	}
	f := &manifestFetcher{
		tuples:      map[string]fetchTuple{},
		modelHost:   modelHost,
		modelAddr:   modelAddr,
		fetchEnd:    end,
		requestCap:  int(l.Requests),
		bytesCap:    l.ResponseBytes,
		eachCap:     l.ResponseBytesEach,
		redirectCap: int(l.Redirects),
		now:         now,
		callTimeout: fetchCallTimeout,
		slot:        make(chan struct{}, 1),
		streak:      map[string]int{},
	}
	for _, mt := range m.Tuples {
		t, err := validTuple(mt)
		if err != nil {
			return nil, err
		}
		if t.name == modelHost || netip.AddrPortFrom(t.addr, t.port) == modelAddr {
			return nil, errors.New("a tuple is the model endpoint")
		}
		if _, dup := f.tuples[t.key()]; dup {
			return nil, errors.New("duplicate tuple")
		}
		f.tuples[t.key()] = t
	}
	f.built = f.newTool()
	return f, nil
}

func validTuple(mt manifestTupleFile) (fetchTuple, error) {
	if mt.Scheme != "http" && mt.Scheme != "https" {
		return fetchTuple{}, errors.New("a tuple's scheme is not http or https")
	}
	name := strings.ToLower(mt.Name)
	if !plainHostName(name) {
		return fetchTuple{}, errors.New("a tuple's name is not a plain ASCII host name")
	}
	addr, err := netip.ParseAddr(mt.Address)
	if err != nil || addr.Zone() != "" || addr.IsUnspecified() || addr.IsMulticast() {
		return fetchTuple{}, errors.New("a tuple's address is not a unicast IP address")
	}
	if mt.Port < 1 || mt.Port > 65535 {
		return fetchTuple{}, errors.New("a tuple's port is outside 1 to 65535")
	}
	return fetchTuple{scheme: mt.Scheme, name: name, addr: addr.Unmap(), port: uint16(mt.Port)}, nil
}

// plainHostName reports whether s is a lower-case ASCII DNS name with no
// trailing dot, whose last label is not all digits (so no IP literal passes).
func plainHostName(s string) bool {
	if s == "" || len(s) > 253 {
		return false
	}
	labels := strings.Split(s, ".")
	for _, l := range labels {
		if l == "" || len(l) > 63 || l[0] == '-' || l[len(l)-1] == '-' {
			return false
		}
		for i := 0; i < len(l); i++ {
			c := l[i]
			if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
				return false
			}
		}
	}
	last := labels[len(labels)-1]
	return strings.Trim(last, "0123456789") != ""
}

func effectivePort(scheme, port string) (uint16, bool) {
	if port == "" {
		switch scheme {
		case "http":
			return 80, true
		case "https":
			return 443, true
		}
		return 0, false
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 || strconv.Itoa(n) != port {
		return 0, false
	}
	return uint16(n), true
}

// parseFetchURL parses a URL the model or a Location header wrote, once, and
// refuses anything but a plain absolute http(s) URL with no credentials.
// base resolves a relative Location; it is nil for the model's own URL.
func parseFetchURL(raw string, base *url.URL) (*url.URL, string) {
	if raw == "" || len(raw) > maxFetchURLBytes {
		return nil, "the URL is empty or too long"
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] <= ' ' || raw[i] >= 0x7f {
			return nil, "the URL has a byte that is not printable ASCII"
		}
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, "the URL does not parse"
	}
	if u.Host != "" || u.Scheme != "" {
		// The authority must appear verbatim: no escapes, no userinfo.
		prefix := "//"
		if u.Scheme != "" {
			prefix = u.Scheme + "://"
		}
		rest, ok := strings.CutPrefix(strings.ToLower(raw), prefix)
		if !ok || u.User != nil || !authorityIs(rest, strings.ToLower(u.Host)) {
			return nil, "the URL carries credentials or an encoded authority"
		}
	}
	if base != nil {
		u = base.ResolveReference(u)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, "the scheme is not http or https"
	}
	if u.Opaque != "" || u.Host == "" {
		return nil, "the URL has no host"
	}
	if u.User != nil {
		return nil, "the URL carries credentials"
	}
	return u, ""
}

func authorityIs(rest, host string) bool {
	after, ok := strings.CutPrefix(rest, host)
	return ok && host != "" && (after == "" || strings.ContainsAny(after[:1], "/?#"))
}

// admit is the refusal point for one request: it reads the manifest and the
// run's totals only. On success it reserves the request in the totals.
func (f *manifestFetcher) admit(u *url.URL) (fetchTuple, string) {
	host := strings.ToLower(u.Hostname())
	if strings.TrimSuffix(host, ".") == f.modelHost {
		return fetchTuple{}, "the destination is the model endpoint"
	}
	port, ok := effectivePort(u.Scheme, u.Port())
	if !ok || !plainHostName(host) {
		return fetchTuple{}, "the destination is not a manifest tuple"
	}
	t, ok := f.tuples[fetchTuple{scheme: u.Scheme, name: host, port: port}.key()]
	if !ok {
		return fetchTuple{}, "the destination is not a manifest tuple"
	}
	if !f.now().Before(f.fetchEnd) {
		return fetchTuple{}, "the fetch end has passed"
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	switch {
	case f.requests >= f.requestCap:
		return fetchTuple{}, "the run's request total is used up"
	case f.bytes+f.eachCap > f.bytesCap:
		return fetchTuple{}, "the run's response byte total is used up"
	case f.streak[t.key()] >= throttleStreakLimit:
		return fetchTuple{}, "the destination answered 429 or 503 five times in a row; fetching from it has ended"
	}
	f.requests++
	return t, ""
}

func (f *manifestFetcher) answered(t fetchTuple, status int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if status == http.StatusTooManyRequests || status == http.StatusServiceUnavailable {
		f.streak[t.key()]++
	} else {
		f.streak[t.key()] = 0
	}
}

func (f *manifestFetcher) counted(n int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.bytes += n
}

func (f *manifestFetcher) counts() (requests int, used int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.requests, f.bytes
}

// roundTrip sends the fixed GET for target to t's address. It resolves no
// name, uses no proxy, sends no cookie and follows no redirect.
func (f *manifestFetcher) roundTrip(ctx context.Context, t fetchTuple, target *url.URL) (*http.Response, error) {
	dialTo := netip.AddrPortFrom(t.addr, t.port).String()
	tr := &http.Transport{
		Proxy: nil,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if network != "tcp" || addr != t.hostPort() {
				return nil, errors.New("refused: the dial is not the tuple's")
			}
			var d net.Dialer
			return d.DialContext(ctx, "tcp", dialTo)
		},
		TLSClientConfig:        &tls.Config{ServerName: t.name, RootCAs: f.roots, MinVersion: tls.VersionTLS12},
		TLSNextProto:           map[string]func(string, *tls.Conn) http.RoundTripper{},
		DisableKeepAlives:      true,
		DisableCompression:     true,
		MaxResponseHeaderBytes: maxFetchHeaderBytes,
	}
	defer tr.CloseIdleConnections()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header = http.Header{"User-Agent": {fetchUserAgent}, "Accept": {"*/*"}}
	return tr.RoundTrip(req)
}

// canonical rebuilds u from the tuple: the tuple's name, its port when not the
// scheme's default, and u's path and query; no userinfo and no fragment.
func canonical(t fetchTuple, u *url.URL) *url.URL {
	host := t.name
	if def, _ := effectivePort(t.scheme, ""); def != t.port {
		host = t.hostPort()
	}
	return &url.URL{Scheme: t.scheme, Host: host, Path: u.Path, RawPath: u.RawPath, RawQuery: u.RawQuery}
}

func isRedirect(status int) bool {
	switch status {
	case http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther,
		http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
		return true
	}
	return false
}

func refusedFetch(why string) actool.Result {
	homelabmetrics.CountFetch("refused")
	return actool.Errorf("Refused: " + why + ". WebFetch reaches only this run's manifest destinations, by GET.")
}

// call runs one WebFetch call: at most one at a time, each hop admitted by
// the manifest, the whole call bounded by the call timeout.
func (f *manifestFetcher) call(ctx context.Context, rawURL string) (actool.Result, error) {
	if f == nil {
		return refusedFetch("this run has no valid manifest"), nil
	}
	u, why := parseFetchURL(rawURL, nil)
	if why != "" {
		return refusedFetch(why), nil
	}
	select {
	case f.slot <- struct{}{}:
		defer func() { <-f.slot }()
	case <-ctx.Done():
		return refusedFetch("the call was cancelled while another fetch ran"), nil
	}
	// The call ends at the call timeout or the fetch end, whichever is first.
	cctx, cancel := context.WithTimeout(ctx, min(f.callTimeout, f.fetchEnd.Sub(f.now())))
	defer cancel()
	for hop := 0; ; hop++ {
		t, why := f.admit(u)
		if why != "" {
			return refusedFetch(why), nil
		}
		homelabmetrics.CountFetch("admitted")
		target := canonical(t, u)
		resp, err := f.roundTrip(cctx, t, target)
		if err != nil {
			return actool.Errorf("Error fetching " + target.String() + ": " + err.Error()), nil
		}
		f.answered(t, resp.StatusCode)
		if isRedirect(resp.StatusCode) {
			loc := resp.Header.Get("Location")
			resp.Body.Close()
			if loc == "" {
				return actool.Errorf(fmt.Sprintf("[%d] %s: a redirect with no Location", resp.StatusCode, target)), nil
			}
			if hop >= f.redirectCap {
				return refusedFetch(fmt.Sprintf("more than %d redirects", f.redirectCap)), nil
			}
			next, why := parseFetchURL(loc, target)
			if why != "" {
				return refusedFetch("redirect from " + target.String() + ": " + why), nil
			}
			u = next
			continue
		}
		body, rerr := io.ReadAll(io.LimitReader(resp.Body, f.eachCap))
		resp.Body.Close()
		f.counted(int64(len(body)))
		var b strings.Builder
		fmt.Fprintf(&b, "[%d %s] %s\n", resp.StatusCode, http.StatusText(resp.StatusCode), target)
		for _, h := range []string{"Content-Type", "Server"} {
			if v := resp.Header.Get(h); v != "" {
				fmt.Fprintf(&b, "%s: %s\n", h, v)
			}
		}
		b.WriteString("\n")
		b.Write(body)
		if int64(len(body)) == f.eachCap {
			fmt.Fprintf(&b, "\n[body reached the %d-byte limit; it may be truncated]", f.eachCap)
		}
		if rerr != nil {
			b.WriteString("\n[body read ended: " + rerr.Error() + "]")
		}
		return actool.Text(b.String()), nil
	}
}

func (f *manifestFetcher) tool() actool.CoreTool { return f.built }

func (f *manifestFetcher) newTool() actool.CoreTool {
	return actool.Build(actool.Spec{
		Name: "WebFetch",
		Description: "Fetches an http(s) URL by GET and returns the status, the content type and the raw body (at most 2 MiB). " +
			"Only this run's manifest destinations (scheme, host and port) can be reached; anything else, credentials in the URL, " +
			"and a redirect off the manifest are refused. Requests are counted against the run's totals.",
		Schema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"url":     map[string]any{"type": "string", "description": "The absolute http(s) URL to fetch, on a manifest destination."},
				"extract": map[string]any{"type": "boolean", "description": "Accepted for compatibility; the raw body is always returned."},
			},
			"required": []any{"url"},
		},
		Permissions: func(context.Context, json.RawMessage, permission.Context) permission.Decision {
			return permission.Allowed()
		},
		Run: func(ctx context.Context, input json.RawMessage, _ *actool.ToolContext) (actool.Result, error) {
			var in struct {
				URL     string `json:"url"`
				Extract bool   `json:"extract"`
			}
			if json.Unmarshal(input, &in) != nil {
				return refusedFetch("the input is not {\"url\": string}"), nil
			}
			return f.call(ctx, in.URL)
		},
	})
}
