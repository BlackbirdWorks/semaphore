// Package kubefake is a fake of the Kubernetes API for the tests of the ConfigMap flag source: it serves
// GET /api/v1/namespaces/<namespace>/configmaps/<name> as the API server does (a ConfigMap document with its
// resourceVersion that moves on every write, a Status document for 401, 403, 404, 429 and 5xx), checks a bearer token,
// and records what the client sent. What it models is from the documentation of the API; it has not been compared with a
// real API server.
package kubefake

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/testhelpers/apifake"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

// Request is what one request carried.
type Request struct {
	// Method is the HTTP method.
	Method string
	// URI is the request line target as it was sent.
	URI string
	// Authorization is the header of that name.
	Authorization string
	// Accept is the header of that name.
	Accept string
	// UserAgent is the header of that name.
	UserAgent string
}

// state is the part of a ConfigMap the fake keeps.
type state struct {
	Data map[string]string
	BinaryData map[string][]byte
	ResourceVersion string
	Created time.Time
}

// Server is an [http.Handler] for the ConfigMap API. The documents are served by the embedded [httpfake.Server] (Hang
// and Counts).
type Server struct {
	*httpfake.Server

	maps    map[string]*state
	docs    map[string][]byte
	hold    func(context.Context) error
	stall   func(context.Context) error
	seen    apifake.Journal[Request]
	gate    apifake.Gate
	mu      sync.Mutex
	version int
	failing int
}

// New returns a server with no ConfigMap.
func New() *Server {
	return &Server{Server: httpfake.New(httpfake.None), maps: map[string]*state{}, docs: map[string][]byte{}}
}

func path(namespace, name string) string {
	return "api/v1/namespaces/" + namespace + "/configmaps/" + name
}

// document is the JSON of a ConfigMap as the API server sends it.
func document(namespace, name string, cm *state) []byte {
	out, _ := json.Marshal(map[string]any{
		"kind": "ConfigMap", "apiVersion": "v1",
		"metadata": map[string]any{
			"name": name, "namespace": namespace, "resourceVersion": cm.ResourceVersion,
			"creationTimestamp": cm.Created.UTC().Format(time.RFC3339),
		},
		"data": cm.Data, "binaryData": cm.BinaryData,
	})

	return out
}

// publish stores the document of the ConfigMap, with a new resourceVersion. The caller holds the lock.
func (s *Server) publish(namespace, name string, cm *state) {
	s.version++
	cm.ResourceVersion = strconv.Itoa(s.version)
	doc := document(namespace, name, cm)
	s.docs[path(namespace, name)] = doc
	s.Server.Put(path(namespace, name), doc)
}

// Create makes the ConfigMap, or replaces it by a new one (a deleted and created ConfigMap has a new creation time).
func (s *Server) Create(namespace, name string, data map[string]string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	cm := &state{Data: map[string]string{}, BinaryData: map[string][]byte{}, Created: clock.Now()}
	for key, value := range data {
		cm.Data[key] = value
	}

	s.maps[path(namespace, name)] = cm
	s.publish(namespace, name, cm)
}

// SetKey writes one key of an existing ConfigMap: text goes to data when it is valid UTF-8, as the API requires, and to
// binaryData otherwise. The ConfigMap is created when it does not exist.
func (s *Server) SetKey(namespace, name, key string, value []byte) {
	s.mu.Lock()
	cm := s.maps[path(namespace, name)]
	s.mu.Unlock()

	if cm == nil {
		s.Create(namespace, name, nil)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	cm = s.maps[path(namespace, name)]

	delete(cm.Data, key)
	delete(cm.BinaryData, key)

	if utf8.Valid(value) {
		cm.Data[key] = string(value)
	} else {
		cm.BinaryData[key] = append([]byte(nil), value...)
	}

	s.publish(namespace, name, cm)
}

// RemoveKey deletes one key of a ConfigMap.
func (s *Server) RemoveKey(namespace, name, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	cm := s.maps[path(namespace, name)]
	if cm == nil {
		return
	}

	delete(cm.Data, key)
	delete(cm.BinaryData, key)
	s.publish(namespace, name, cm)
}

// DeleteConfigMap deletes the ConfigMap: it is answered 404.
func (s *Server) DeleteConfigMap(namespace, name string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.maps, path(namespace, name))
	delete(s.docs, path(namespace, name))
	s.Server.Delete(path(namespace, name))
}

// ResourceVersion returns the resourceVersion of the ConfigMap, empty when it does not exist.
func (s *Server) ResourceVersion(namespace, name string) string {
	s.mu.Lock()
	defer s.mu.Unlock()

	if cm := s.maps[path(namespace, name)]; cm != nil {
		return cm.ResourceVersion
	}

	return ""
}

// Fail makes the server answer every request with the status (401, 403, 500, ...) until it is called with zero.
func (s *Server) Fail(status int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.failing = status
}

// RequireToken makes the server answer 401 to a request that does not carry "Bearer <token>". Empty ends the check.
func (s *Server) RequireToken(token string) { s.gate.RequireToken(token) }

// Throttle makes the server answer every request with 429 and a Retry-After of that many seconds. Zero ends it.
func (s *Server) Throttle(retryAfterSeconds int) {
	s.gate.Throttle(http.StatusTooManyRequests, "", time.Time{}, retryAfterSeconds)
}

// Hold makes every request that would be answered call hold first, and give up when it returns an error (the client
// gave up): the request does not answer until hold returns. Nil ends it.
func (s *Server) Hold(hold func(context.Context) error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.hold = hold
}

// Stall makes the answer start, with its full Content-Length and the first half of the document, and then wait in
// stall until it returns, and the rest of the document when stall returns nil. Nil ends it.
func (s *Server) Stall(stall func(context.Context) error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.stall = stall
}

// Requests returns what the requests carried, in order.
func (s *Server) Requests() []Request { return s.seen.All() }

// status writes the Status document of a failure. The message echoes the Authorization header of the request, as a
// careless proxy may: a client that quotes the message of a failed answer would leak the token.
func status(w http.ResponseWriter, code int, reason, echo string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)

	_ = json.NewEncoder(w).Encode(map[string]any{
		"kind": "Status", "apiVersion": "v1", "status": "Failure", "message": reason + " " + echo, "reason": reason, "code": code,
	})
}

// ServeHTTP implements [http.Handler].
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	token := r.Header.Get("Authorization")

	s.seen.Add(Request{
		Method: r.Method, URI: r.RequestURI, Authorization: token, Accept: r.Header.Get("Accept"),
		UserAgent: r.Header.Get("User-Agent"),
	})

	s.mu.Lock()
	failing := s.failing
	key := strings.TrimPrefix(r.URL.Path, "/")
	known := s.maps[key] != nil
	hold, stall, doc := s.hold, s.stall, s.docs[key]
	s.mu.Unlock()

	switch {
	case s.gate.Answered(w):
	case s.gate.Token() != "" && token != "Bearer "+s.gate.Token():
		status(w, http.StatusUnauthorized, "Unauthorized", token)
	case failing != 0:
		status(w, failing, http.StatusText(failing), token)
	case r.Method != http.MethodGet:
		status(w, http.StatusMethodNotAllowed, "MethodNotAllowed", token)
	case !known:
		status(w, http.StatusNotFound, "NotFound", token)
	default:
		s.answer(w, r, hold, stall, doc)
	}
}

// answer serves the document, after the holds of the test.
func (s *Server) answer(
	w http.ResponseWriter, r *http.Request, hold, stall func(context.Context) error, doc []byte,
) {
	if hold != nil && hold(r.Context()) != nil {
		return
	}

	w.Header().Set("Content-Type", "application/json")

	if stall == nil {
		s.Server.ServeHTTP(w, r)

		return
	}

	w.Header().Set("Content-Length", strconv.Itoa(len(doc)))
	_, _ = w.Write(doc[:len(doc)/2])

	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}

	if stall(r.Context()) == nil {
		_, _ = w.Write(doc[len(doc)/2:])
	}
}
