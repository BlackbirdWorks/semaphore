// Package githubfake is a fake of the contents API of GitHub for the tests of the github flag source: the files of one
// branch of one repository, answered with an ETag and 304, a 404 for a file that is away, a token the server requires,
// the answers of an exhausted request limit, a redirect, and a record of what the relay sent (path, ref, token and
// Accept).
package githubfake

import (
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

// Request is what one request carried.
type Request struct {
	// Path is the path of the file in the repository.
	Path string
	// Ref is the ref query of the request.
	Ref string
	// Authorization and Accept are the headers of the request.
	Authorization string
	Accept        string
	// RawQuery is the whole query, to show that nothing else is in it.
	RawQuery string
}

// Server is an [http.Handler] for /<prefix>/repos/<slug>/contents/<path>?ref=<branch>.
type Server struct {
	files    *httpfake.Server
	root     string
	branch   string
	token    string
	limit    string
	reset    time.Time
	dirs     map[string]bool
	seen     []Request
	mu       sync.Mutex
	statusOn int
}

// New returns a server for the repository slug (owner/repo) and the branch. prefix is the path of the API below the
// host: empty for github.com, /api/v3 for GitHub Enterprise Server.
func New(prefix, slug, branch string) *Server {
	return &Server{
		files:  httpfake.New(httpfake.ETag),
		root:   strings.TrimRight(prefix, "/") + "/repos/" + slug + "/contents/",
		branch: branch,
	}
}

// Put sets a file: a new version of the path.
func (s *Server) Put(path string, data []byte) { s.files.Put(path, data) }

// Delete removes a file: the path is answered 404.
func (s *Server) Delete(path string) { s.files.Delete(path) }

// Redirect answers a request for the path with a redirect to the address.
func (s *Server) Redirect(path, address string) { s.files.Redirect(path, address) }

// RequireToken makes the server answer 401 to a request that does not carry "Bearer <token>". Empty removes the rule.
func (s *Server) RequireToken(token string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.token = token
}

// Throttle makes the server answer every request with 403 and no request left, resetting at reset. A zero reset ends
// the throttling.
func (s *Server) Throttle(reset time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.reset, s.statusOn = reset, http.StatusForbidden
	if reset.IsZero() {
		s.statusOn = 0
	}
}

// Secondary makes the server answer every request with 403 and a Retry-After of that many seconds (the secondary
// limit of GitHub). Zero ends it.
func (s *Server) Secondary(seconds int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.limit = ""
	if seconds > 0 {
		s.limit = strconv.Itoa(seconds)
	}
}

// Dir makes the path a directory: the contents API answers a key that is a directory with the JSON listing, also when
// the raw media type was asked for.
func (s *Server) Dir(path string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.dirs == nil {
		s.dirs = map[string]bool{}
	}

	s.dirs[path] = true
}

// Requests returns what the requests carried, in order.
func (s *Server) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]Request(nil), s.seen...)
}

// Counts returns what the file server answered: requests, bodies and 304 answers.
func (s *Server) Counts() httpfake.Counts { return s.files.Counts() }

// ServeHTTP implements [http.Handler].
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path, found := strings.CutPrefix(r.URL.Path, s.root)
	if !found || r.Method != http.MethodGet {
		http.NotFound(w, r)

		return
	}

	s.mu.Lock()
	s.seen = append(s.seen, Request{
		Path: path, Ref: r.URL.Query().Get("ref"), Authorization: r.Header.Get("Authorization"),
		Accept: r.Header.Get("Accept"), RawQuery: r.URL.RawQuery,
	})

	token, status, reset, retry, dir := s.token, s.statusOn, s.reset, s.limit, s.dirs[path]
	s.mu.Unlock()

	switch {
	case status != 0:
		w.Header().Set("X-Ratelimit-Remaining", "0")
		w.Header().Set("X-Ratelimit-Reset", strconv.FormatInt(reset.Unix(), 10))
		http.Error(w, "API rate limit exceeded", status)
	case retry != "":
		w.Header().Set("Retry-After", retry)
		http.Error(w, "secondary rate limit", http.StatusForbidden)
	case token != "" && r.Header.Get("Authorization") != "Bearer "+token:
		http.Error(w, "Bad credentials", http.StatusUnauthorized)
	case r.URL.Query().Get("ref") != s.branch:
		http.NotFound(w, r)
	case dir:
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = w.Write([]byte(`[{"name":"a.yaml","type":"file"}]`))
	default:
		inner := r.Clone(r.Context())
		inner.URL.Path = "/" + path
		s.files.ServeHTTP(w, inner)
	}
}
