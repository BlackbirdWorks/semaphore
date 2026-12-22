// Package gitlabfake is a fake of the repository files API of GitLab for the tests of the gitlab flag source: the raw
// files of one branch of one project, served as GitLab serves them (the project and the file path are each one path
// segment with "/" sent as %2F, a 404 for a file or a project that is not there, a 401 for a wrong token, a 404 for a
// private project without a token, the PRIVATE-TOKEN header, the rate limit answers with the RateLimit-* headers), and
// a record of what the relay sent.
package gitlabfake

import (
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/testhelpers/apifake"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

// Request is what one request carried.
type Request struct {
	// Project and File are the slug and the file path, decoded from their segments.
	Project string
	File    string
	// Ref is the ref query of the request.
	Ref string
	// Token is the PRIVATE-TOKEN header.
	Token string
	// URI is the request line target as it was sent, to show the encoding of the segments.
	URI string
}

// Server is an [http.Handler] for /<prefix>/api/v4/projects/<slug>/repository/files/<path>/raw?ref=<branch>. The
// files are served by the embedded [httpfake.Server] (Put, Delete, Redirect and Counts).
type Server struct {
	*httpfake.Server

	root, slug, branch string
	seen               apifake.Journal[Request]
	gate               apifake.Gate
}

// New returns a server for the project slug (group/project) and the branch. prefix is the path of GitLab below the
// host: empty for gitlab.com, for example /gitlab for a self-managed instance. validators is what the files send.
func New(prefix, slug, branch string, validators httpfake.Validators) *Server {
	return &Server{
		Server: httpfake.New(validators),
		root:   strings.TrimRight(prefix, "/") + "/api/v4/projects/",
		slug:   slug, branch: branch,
	}
}

// RequireToken makes the project private: a request without a token is answered 404 and one with another token 401.
// Empty makes the project public.
func (s *Server) RequireToken(token string) { s.gate.RequireToken(token) }

// Throttle makes the server answer every request with 429, no request left, resetting at reset, and a Retry-After of
// that many seconds (none for zero). A zero reset ends the throttling.
func (s *Server) Throttle(reset time.Time, retryAfterSeconds int) {
	if reset.IsZero() {
		retryAfterSeconds = 0
	}

	s.gate.Throttle(http.StatusTooManyRequests, "RateLimit-", reset, retryAfterSeconds)
}

// Requests returns what the requests carried, in order.
func (s *Server) Requests() []Request { return s.seen.All() }

// ServeHTTP implements [http.Handler].
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	project, file, ok := s.route(r)
	if !ok {
		http.NotFound(w, r)

		return
	}

	s.seen.Add(Request{
		Project: project, File: file, Ref: r.URL.Query().Get("ref"), Token: r.Header.Get("Private-Token"),
		URI: r.RequestURI,
	})

	token := s.gate.Token()

	switch {
	case s.gate.Answered(w):
	case project != s.slug:
		http.NotFound(w, r)
	case token != "" && r.Header.Get("Private-Token") == "":
		http.NotFound(w, r)
	case token != "" && r.Header.Get("Private-Token") != token:
		http.Error(w, "401 Unauthorized", http.StatusUnauthorized)
	case r.URL.Query().Get("ref") != s.branch:
		http.NotFound(w, r)
	default:
		inner := r.Clone(r.Context())
		inner.URL.Path, inner.URL.RawPath = "/"+file, ""
		s.Server.ServeHTTP(w, inner)
	}
}

// route splits the escaped path into the project and the file: exactly <slug>/repository/files/<path>/raw, each of the
// two names one segment. A "/" that was not sent as %2F makes more segments and no route, as on GitLab.
func (s *Server) route(r *http.Request) (string, string, bool) {
	rest, found := strings.CutPrefix(r.URL.EscapedPath(), s.root)

	parts := strings.Split(rest, "/")
	if !found || r.Method != http.MethodGet || len(parts) != 5 || parts[1] != "repository" || parts[2] != "files" ||
		parts[4] != "raw" {
		return "", "", false
	}

	// the path was parsed by net/http, so every escape in it is valid
	//nolint:errcheck // test fake parses/encodes controlled fixture input
	project, _ := url.PathUnescape(parts[0])
	//nolint:errcheck // test fake parses/encodes controlled fixture input
	file, _ := url.PathUnescape(parts[3])

	return project, file, true
}
