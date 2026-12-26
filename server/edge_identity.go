package server

import (
	"fmt"
	"log"
	"net/http"
	"net/netip"
	"net/textproto"
	"os"
	"strings"
)

// Edge identity sign-in: a reverse proxy in front of ARTEX that has already
// authenticated the person (e.g. an Authentik outpost) names them in a header,
// and GET /api/auth/status answers that person with the normal session token.
// It is off unless all three variables are set; then nothing here runs.
const (
	EdgeHeaderEnv = "ARTEX_EDGE_USER_HEADER"
	EdgePeersEnv  = "ARTEX_EDGE_PEERS"
	EdgeUsersEnv  = "ARTEX_EDGE_USERS"
)

// EdgeIdentity is the parsed configuration. Only a request whose TCP peer is in
// peers may assert header; X-Forwarded-For and every other header are never read.
type EdgeIdentity struct {
	header string
	peers  []netip.Prefix
	users  map[string]struct{}
}

// EdgeIdentityFromEnv reads the three variables. It returns nil, nil when any
// of them is unset (the feature is off), and an error when all are set but the
// header name or the peer list is empty or malformed. An empty user list is
// valid and refuses every user.
func EdgeIdentityFromEnv() (*EdgeIdentity, error) {
	header, okH := os.LookupEnv(EdgeHeaderEnv)
	peers, okP := os.LookupEnv(EdgePeersEnv)
	users, okU := os.LookupEnv(EdgeUsersEnv)
	if !okH || !okP || !okU {
		if okH || okP || okU {
			log.Printf("[auth] edge identity is off: %s, %s and %s must all be set", EdgeHeaderEnv, EdgePeersEnv, EdgeUsersEnv)
		}
		return nil, nil
	}
	return parseEdgeIdentity(header, peers, users)
}

func parseEdgeIdentity(header, peers, users string) (*EdgeIdentity, error) {
	header = strings.TrimSpace(header)
	if header == "" || strings.ContainsFunc(header, func(r rune) bool {
		return !(r == '-' || r >= '0' && r <= '9' || r >= 'A' && r <= 'Z' || r >= 'a' && r <= 'z')
	}) {
		return nil, fmt.Errorf("%s must be a header name of letters, digits and '-'", EdgeHeaderEnv)
	}
	p, err := ParseTrustedProxies(peers)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", EdgePeersEnv, err)
	}
	if len(p) == 0 {
		return nil, fmt.Errorf("%s names no peer", EdgePeersEnv)
	}
	e := &EdgeIdentity{header: textproto.CanonicalMIMEHeaderKey(header), peers: p, users: map[string]struct{}{}}
	for _, u := range strings.Split(users, ",") {
		if u = strings.TrimSpace(u); u != "" {
			e.users[u] = struct{}{}
		}
	}
	return e, nil
}

// WithEdgeIdentity turns on edge identity sign-in; nil leaves it off.
func WithEdgeIdentity(e *EdgeIdentity) Option {
	return func(s *Server) { s.edgeID = e }
}

// edgeSignIn answers GET /api/auth/status for a request from an allowed peer
// that carries the identity header, and reports whether it did. Any other
// request returns false untouched, so the caller continues as stock.
func (s *Server) edgeSignIn(w http.ResponseWriter, r *http.Request) bool {
	e := s.edgeID
	if e == nil {
		return false
	}
	addr, err := netip.ParseAddrPort(r.RemoteAddr)
	if err != nil || !isTrusted(addr.Addr(), e.peers) {
		return false
	}
	vals := r.Header.Values(e.header)
	if len(vals) == 0 {
		return false
	}
	// 403, not 401: the frontend treats any 401 as an expired session and redirects to /login.
	if _, ok := e.users[vals[0]]; len(vals) != 1 || !ok {
		writeErr(w, 403, "This user may not sign in to ARTEX")
		return true
	}
	if s.pwdState.Load() == pwdUnreadable {
		s.loadPasswordVersion()
	}
	if s.pwdState.Load() == pwdUnreadable {
		writeErr(w, 503, errDataSourceUnavailable)
		return true
	}
	tok, err := signJWTVersion(s.jwtKey, s.pwdVersion.Load())
	if err != nil {
		writeErr(w, 500, "token generation failed")
		return true
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, 200, map[string]any{"initialized": true, "token": tok})
	return true
}
