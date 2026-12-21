// Package httpfake is a file server for the tests of the http flag source: files by key, with the validators a test
// chooses (ETag, Last-Modified or none), conditional requests, a removed file answered 404, a redirect, a required
// header, a hang, and counters of what the relay asked.
package httpfake

import (
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// The validators a [Server] can send.
const (
	// ETag sends an ETag and answers If-None-Match with 304.
	ETag Validators = iota
	// LastModified sends Last-Modified and answers If-Modified-Since with 304.
	LastModified
	// None sends no validator: every request is answered with the whole file.
	None
)

// Validators is what the server sends to let a client ask again conditionally.
type Validators int

// Counts are the requests a server answered.
type Counts struct {
	// Requests is every request that reached the handler.
	Requests int64
	// Bodies is the number of answers that carried a file.
	Bodies int64
	// NotModified is the number of 304 answers.
	NotModified int64
}

type file struct {
	data    []byte
	version int
}

// Server is an [http.Handler] that serves files at /<key>.
type Server struct {
	files      map[string]file
	redirects  map[string]string
	required   map[string]string
	hang       chan struct{}
	mu         sync.Mutex
	validators Validators
	requests   atomic.Int64
	bodies     atomic.Int64
	notMod     atomic.Int64
	versions   int
}

// New returns a server that sends the validators.
func New(validators Validators) *Server {
	return &Server{
		files: map[string]file{}, redirects: map[string]string{}, required: map[string]string{}, validators: validators,
	}
}

// Put sets a file: a new version of the key.
func (s *Server) Put(key string, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.versions++
	s.files[key] = file{data: append([]byte(nil), data...), version: s.versions}
}

// Delete removes a file: the key is answered 404.
func (s *Server) Delete(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.files, key)
}

// Redirect answers a request for the key with a redirect to the address.
func (s *Server) Redirect(key, address string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.redirects[key] = address
}

// RequireHeader makes the server answer 401 to a request that does not carry the header with this value.
func (s *Server) RequireHeader(name, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.required[name] = value
}

// Hang makes every later request wait until release is called (or the client gives up).
func (s *Server) Hang() func() {
	s.mu.Lock()
	defer s.mu.Unlock()

	gate := make(chan struct{})
	s.hang = gate

	var once sync.Once

	return func() { once.Do(func() { close(gate) }) }
}

// Counts returns what the server answered so far.
func (s *Server) Counts() Counts {
	return Counts{Requests: s.requests.Load(), Bodies: s.bodies.Load(), NotModified: s.notMod.Load()}
}

// modified is the Last-Modified of a version: one day apart, long before any clock of a test.
func modified(version int) time.Time {
	return time.Date(2020, time.January, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, version)
}

// ServeHTTP implements [http.Handler].
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.requests.Add(1)

	key := strings.TrimPrefix(r.URL.Path, "/")

	s.mu.Lock()
	found, ok := s.files[key]
	target, redirected := s.redirects[key]
	gate := s.hang
	required := maps.Clone(s.required)

	s.mu.Unlock()

	if gate != nil {
		select {
		case <-gate:
		case <-r.Context().Done():
			return
		}
	}

	for name, value := range required {
		if r.Header.Get(name) != value {
			http.Error(w, "unauthorized", http.StatusUnauthorized)

			return
		}
	}

	switch {
	case redirected:
		http.Redirect(w, r, target, http.StatusFound)
	case !ok:
		http.NotFound(w, r)
	default:
		s.serve(w, r, found)
	}
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request, found file) {
	switch s.validators {
	case ETag:
		tag := `"v` + strconv.Itoa(found.version) + `"`
		w.Header().Set("ETag", tag)

		if r.Header.Get("If-None-Match") == tag {
			s.notMod.Add(1)
			w.WriteHeader(http.StatusNotModified)

			return
		}
	case LastModified:
		when := modified(found.version)
		w.Header().Set("Last-Modified", when.Format(http.TimeFormat))

		since, err := http.ParseTime(r.Header.Get("If-Modified-Since"))
		if err == nil && !when.After(since) {
			s.notMod.Add(1)
			w.WriteHeader(http.StatusNotModified)

			return
		}
	case None:
	}

	s.bodies.Add(1)
	w.Header().Set("Content-Length", strconv.Itoa(len(found.data)))

	_, err := w.Write(found.data)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)

		return
	}
}
