// Package githubfake is a fake of the contents API of GitHub for the tests of the github flag source: the files of one
// branch of one repository, answered with an ETag and 304, a 404 for a file that is away, a token the server requires,
// the answers of an exhausted request limit, a redirect, and a record of what the relay sent (path, ref, token and
// Accept).
package githubfake

import (
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/testhelpers/apifake"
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
	files   *httpfake.Server
	dirs    map[string]bool
	issue   func(jwt string) (int, string)
	header  http.Header
	root    string
	apiURL  string
	appBase string
	branch  string
	jwts    []string
	gate    apifake.Gate
	seen    apifake.Journal[Request]
	appMu   sync.Mutex
	dirMu   sync.Mutex
}

// New returns a server for the repository slug (owner/repo) and the branch. prefix is the path of the API below the
// host: empty for github.com, /api/v3 for GitHub Enterprise Server.
func New(prefix, slug, branch string) *Server {
	return &Server{
		files:   httpfake.New(httpfake.ETag),
		appBase: strings.TrimRight(prefix, "/") + "/app/installations/",
		root:    strings.TrimRight(prefix, "/") + "/repos/" + slug + "/contents/",
		branch:  branch,
	}
}

// Put sets a file: a new version of the path.
func (s *Server) Put(path string, data []byte) { s.files.Put(path, data) }

// Delete removes a file: the path is answered 404.
func (s *Server) Delete(path string) { s.files.Delete(path) }

// Redirect answers a request for the path with a redirect to the address.
func (s *Server) Redirect(path, address string) { s.files.Redirect(path, address) }

// RequireToken makes the server answer 401 to a request that does not carry "Bearer <token>". Empty removes the rule.
func (s *Server) RequireToken(token string) { s.gate.RequireToken(token) }

// Throttle makes the server answer every request with 403 and no request left, resetting at reset. A zero reset ends
// the throttling.
func (s *Server) Throttle(reset time.Time) {
	s.gate.Throttle(http.StatusForbidden, "X-RateLimit-", reset, 0)
}

// Secondary makes the server answer every request with 403 and a Retry-After of that many seconds (the secondary
// limit of GitHub). Zero ends it.
func (s *Server) Secondary(seconds int) {
	s.gate.Throttle(http.StatusForbidden, "X-RateLimit-", time.Time{}, seconds)
}

// Dir makes the path a directory: the contents API answers a key that is a directory with the JSON listing, also when
// the raw media type was asked for.
func (s *Server) Dir(path string) {
	s.dirMu.Lock()
	defer s.dirMu.Unlock()

	if s.dirs == nil {
		s.dirs = map[string]bool{}
	}

	s.dirs[path] = true
}

// Installation makes the server answer POST /app/installations/<id>/access_tokens, the exchange of the JWT of a
// GitHub App for an installation token. issue gets the bearer JWT of the request and returns the status and the body
// of the answer; it may call [Server.RequireToken] for the token it hands out. It is called under no lock of the fake.
func (s *Server) Installation(id int64, issue func(jwt string) (status int, body string)) {
	s.appMu.Lock()
	defer s.appMu.Unlock()

	s.apiURL = s.appBase + strconv.FormatInt(id, 10) + "/access_tokens"
	s.issue = issue
}

// ExchangeHeader sets a header of every answer of the exchange, for example Retry-After or X-RateLimit-Remaining.
func (s *Server) ExchangeHeader(name, value string) {
	s.appMu.Lock()
	defer s.appMu.Unlock()

	if s.header == nil {
		s.header = http.Header{}
	}

	s.header.Set(name, value)
}

// Exchanges returns the JWT of each exchange request, in order.
func (s *Server) Exchanges() []string {
	s.appMu.Lock()
	defer s.appMu.Unlock()

	return append([]string(nil), s.jwts...)
}

// Requests returns what the requests carried, in order.
func (s *Server) Requests() []Request { return s.seen.All() }

// Counts returns what the file server answered: requests, bodies and 304 answers.
func (s *Server) Counts() httpfake.Counts { return s.files.Counts() }

// ServeHTTP implements [http.Handler].
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.appMu.Lock()
	app := s.issue != nil && r.Method == http.MethodPost && r.URL.Path == s.apiURL
	s.appMu.Unlock()

	if app {
		s.exchange(w, r)

		return
	}

	path, found := strings.CutPrefix(r.URL.Path, s.root)
	if !found || r.Method != http.MethodGet {
		http.NotFound(w, r)

		return
	}

	s.seen.Add(Request{
		Path: path, Ref: r.URL.Query().Get("ref"), Authorization: r.Header.Get("Authorization"),
		Accept: r.Header.Get("Accept"), RawQuery: r.URL.RawQuery,
	})

	s.dirMu.Lock()
	dir := s.dirs[path]
	s.dirMu.Unlock()

	token := s.gate.Token()

	switch {
	case s.gate.Answered(w):
	case token != "" && r.Header.Get("Authorization") != "Bearer "+token:
		http.Error(w, "Bad credentials", http.StatusUnauthorized)
	case r.URL.Query().Get("ref") != s.branch:
		http.NotFound(w, r)
	case dir:
		w.Header().Set("Content-Type", "application/json; charset=utf-8")

		_, err := w.Write([]byte(`[{"name":"a.yaml","type":"file"}]`))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)

			return
		}
	default:
		inner := r.Clone(r.Context())
		inner.URL.Path = "/" + path
		s.files.ServeHTTP(w, inner)
	}
}

func (s *Server) exchange(w http.ResponseWriter, r *http.Request) {
	jwt, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")

	s.appMu.Lock()
	s.jwts = append(s.jwts, jwt)
	issue := s.issue
	header := s.header.Clone()
	s.appMu.Unlock()

	status, body := issue(jwt)

	maps.Copy(w.Header(), header)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	_, err := w.Write([]byte(body))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)

		return
	}
}
