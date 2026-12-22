// Package bitbucketfake is a fake of the source API of Bitbucket Cloud for the tests of the bitbucket flag source: the
// files of one repository at a branch (a .json file as application/json, any other as text/plain), served at
// /2.0/repositories/<workspace>/<repo>/src/<ref>/<path> as the documentation of Bitbucket describes it (the ref is
// one path segment, a directory is answered with a JSON listing, a Bearer token is checked, an exhausted limit is a
// 429), and a record of what the relay sent. What it models is from the documentation of Bitbucket and from the
// retriever of GO Feature Flag; it has not been compared with the real service.
package bitbucketfake

import (
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/testhelpers/apifake"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

// routeParts is the number of parts of <workspace>/<repo>/src/<ref>/<path>.
const routeParts = 5

// Request is what one request carried.
type Request struct {
	// Workspace and Repo are the repository, decoded from their segments.
	Workspace string
	Repo      string
	// Ref is the first segment after src, decoded: the branch, or a commit.
	Ref string
	// Path is the path of the file, decoded.
	Path string
	// Authorization is the header of that name.
	Authorization string
	// URI is the request line target as it was sent, to show the encoding of the segments.
	URI string
}

// Server is an [http.Handler] for /<prefix>/2.0/repositories/<slug>/src/<ref>/<path>. The files are served by the
// embedded [httpfake.Server] (Put, Delete, Redirect and Counts).
type Server struct {
	*httpfake.Server

	refs      map[string]bool
	dirs      map[string]bool
	root      string
	workspace string
	repo      string
	seen      apifake.Journal[Request]
	gate      apifake.Gate
	mu        sync.Mutex
}

// target is what a request asks for.
type target struct {
	workspace, repo, ref, file string
}

// New returns a server for the repository slug (workspace/repo) and the branch. prefix is the path of the API below
// the host: empty for bitbucket.org. validators is what the files send.
func New(prefix, slug, branch string, validators httpfake.Validators) *Server {
	workspace, repo, _ := strings.Cut(slug, "/")

	return &Server{
		Server:    httpfake.New(validators),
		refs:      map[string]bool{branch: true},
		root:      strings.TrimRight(prefix, "/") + "/2.0/repositories/",
		workspace: workspace,
		repo:      repo,
	}
}

// AddRef makes a ref (a commit, a second branch) serve the same files as the branch.
func (s *Server) AddRef(ref string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.refs[ref] = true
}

// Dir makes the path a directory: the API answers it with the JSON listing.
func (s *Server) Dir(path string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.dirs == nil {
		s.dirs = map[string]bool{}
	}

	s.dirs[path] = true
}

// RequireToken makes the repository private: a request that does not carry "Bearer <token>" is answered 401. Empty
// makes the repository public.
func (s *Server) RequireToken(token string) { s.gate.RequireToken(token) }

// Throttle makes the server answer every request with 429, no request left, resetting at reset, and a Retry-After of
// that many seconds (none for zero). A zero reset ends the throttling.
func (s *Server) Throttle(reset time.Time, retryAfterSeconds int) {
	if reset.IsZero() {
		retryAfterSeconds = 0
	}

	s.gate.Throttle(http.StatusTooManyRequests, "X-RateLimit-", reset, retryAfterSeconds)
}

// Requests returns what the requests carried, in order.
func (s *Server) Requests() []Request { return s.seen.All() }

// ServeHTTP implements [http.Handler].
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	dest, ok := s.route(r)
	if !ok {
		http.NotFound(w, r)

		return
	}

	token := r.Header.Get("Authorization")

	s.seen.Add(Request{
		Workspace: dest.workspace, Repo: dest.repo, Ref: dest.ref, Path: dest.file, Authorization: token,
		URI: r.RequestURI,
	})

	s.mu.Lock()
	known, dir := s.refs[dest.ref], s.dirs[dest.file]
	s.mu.Unlock()

	switch {
	case s.gate.Answered(w):
	case s.gate.Token() != "" && token != "Bearer "+s.gate.Token():
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
	case dest.workspace != s.workspace || dest.repo != s.repo || !known:
		http.NotFound(w, r)
	case dir:
		w.Header().Set("Content-Type", "application/json")
		//nolint:errcheck // best-effort write in test fake server
		_, _ = w.Write([]byte(`{"pagelen":10,"page":1,"values":[{"path":"a.yaml","type":"commit_file"}]}`))
	default:
		// the media type follows the extension of the file
		w.Header().Set("Content-Type", mediaOf(dest.file))

		inner := r.Clone(r.Context())
		inner.URL.Path, inner.URL.RawPath = "/"+dest.file, ""
		s.Server.ServeHTTP(w, inner)
	}
}

// mediaOf is the media type a file is served with: application/json for a .json file, text/plain otherwise.
func mediaOf(file string) string {
	if strings.HasSuffix(strings.ToLower(file), ".json") {
		return "application/json"
	}

	return "text/plain; charset=utf-8"
}

// route splits the escaped path into the repository, the ref and the file: <workspace>/<repo>/src/<ref>/<path>, the
// ref being one segment. A "/" in a branch that was not sent as %2F makes the first part the ref and the rest the
// path, as on Bitbucket.
func (s *Server) route(r *http.Request) (target, bool) {
	rest, found := strings.CutPrefix(r.URL.EscapedPath(), s.root)

	parts := strings.SplitN(rest, "/", routeParts)
	if !found || r.Method != http.MethodGet || len(parts) != routeParts || parts[2] != "src" || parts[4] == "" {
		return target{}, false
	}

	// the path was parsed by net/http, so every escape in it is valid
	var got target

	//nolint:errcheck // test fake parses/encodes controlled fixture input
	got.workspace, _ = url.PathUnescape(parts[0])
	//nolint:errcheck // test fake parses/encodes controlled fixture input
	got.repo, _ = url.PathUnescape(parts[1])
	//nolint:errcheck // test fake parses/encodes controlled fixture input
	got.ref, _ = url.PathUnescape(parts[3])
	//nolint:errcheck // test fake parses/encodes controlled fixture input
	got.file, _ = url.PathUnescape(parts[4])

	return got, true
}
