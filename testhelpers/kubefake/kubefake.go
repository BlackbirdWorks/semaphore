// Package kubefake is a fake of the Kubernetes API for the tests of the ConfigMap flag source: it serves
// GET /api/v1/namespaces/<namespace>/configmaps/<name> as the API server does (a ConfigMap document with its
// resourceVersion that moves on every write, a Status document for 401, 403, 404, 429 and 5xx), checks a bearer
// token, and records what the client sent. What it models is from the documentation of the API; it has not been
// compared with a real API server.
package kubefake

import (
	"context"
	"encoding/json/v2"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/apifake"
	"github.com/blackbirdworks/semaphore/testhelpers/httpfake"
)

// openedBuffer is the number of stream openings that [Server.WatchOpened] holds.
const openedBuffer = 64

// The kind and the status of the document of a failed answer.
const (
	kindStatus    = "Status"
	statusFailure = "Failure"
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
	created         time.Time
	data            map[string]string
	binaryData      map[string][]byte
	resourceVersion string
	uid             string
}

// metadata is the metadata of the document of a ConfigMap.
type metadata struct {
	Name            string `json:"name"`
	Namespace       string `json:"namespace"`
	UID             string `json:"uid"`
	ResourceVersion string `json:"resourceVersion"`
	Created         string `json:"creationTimestamp"`
}

// configMapDoc is the document of a ConfigMap as the API server sends it.
type configMapDoc struct {
	Data       map[string]string `json:"data"`
	BinaryData map[string][]byte `json:"binaryData"`
	Kind       string            `json:"kind"`
	APIVersion string            `json:"apiVersion"`
	Metadata   metadata          `json:"metadata"`
}

// statusDoc is the document of a failed answer.
type statusDoc struct {
	Kind       string `json:"kind"`
	APIVersion string `json:"apiVersion"`
	Status     string `json:"status"`
	Message    string `json:"message"`
	Reason     string `json:"reason"`
	Code       int    `json:"code"`
}

// Server is an [http.Handler] for the ConfigMap API. The documents are served by the embedded [httpfake.Server] (its
// Counts).
type Server struct {
	*httpfake.Server

	maps    map[string]*state
	docs    map[string][]byte
	opened  chan struct{}
	streams []*watchStream
	hold    func(context.Context) error
	stall   func(context.Context) error
	seen    apifake.Journal[Request]
	gate    apifake.Gate
	mu      sync.Mutex
	version int
	uids    int
	failing int
	// streamError is the code of the error frame that every new stream starts with, zero for none.
	streamError int
	// resumeFailing is the status of the watch requests that carry a resourceVersion, zero for none.
	resumeFailing int
	// watchFailing is the status of the watch requests only, zero for none.
	watchFailing int
	// expire makes the next watch request that carries a resourceVersion get a 410 event.
	expire bool
}

// New returns a server with no ConfigMap.
func New() *Server {
	return &Server{
		Server: httpfake.New(httpfake.None), maps: map[string]*state{}, docs: map[string][]byte{},
		opened: make(chan struct{}, openedBuffer),
	}
}

func path(namespace, name string) string {
	return "api/v1/namespaces/" + namespace + "/configmaps/" + name
}

// Create makes the ConfigMap, or replaces it by a new one (a deleted and created ConfigMap has a new creation time).
func (s *Server) Create(namespace, name string, data map[string]string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.uids++

	entry := &state{
		data: map[string]string{}, binaryData: map[string][]byte{}, created: clock.Now(),
		uid: "uid-" + strconv.Itoa(s.uids),
	}
	maps.Copy(entry.data, data)

	kind := "ADDED"
	if s.maps[path(namespace, name)] != nil {
		kind = "MODIFIED"
	}

	s.maps[path(namespace, name)] = entry
	s.publish(namespace, name, entry)
	s.sendState(kind, namespace, name, s.docs[path(namespace, name)])
}

// SetKey writes one key of a ConfigMap: text goes to data when it is valid UTF-8, as the API requires, and to
// binaryData otherwise. The ConfigMap is created when it does not exist.
func (s *Server) SetKey(namespace, name, key string, value []byte) {
	s.mu.Lock()
	entry := s.maps[path(namespace, name)]
	s.mu.Unlock()

	if entry == nil {
		s.Create(namespace, name, nil)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	entry = s.maps[path(namespace, name)]

	delete(entry.data, key)
	delete(entry.binaryData, key)

	if utf8.Valid(value) {
		entry.data[key] = string(value)
	} else {
		entry.binaryData[key] = append([]byte(nil), value...)
	}

	s.publish(namespace, name, entry)
	s.sendState("MODIFIED", namespace, name, s.docs[path(namespace, name)])
}

// RemoveKey deletes one key of a ConfigMap.
func (s *Server) RemoveKey(namespace, name, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry := s.maps[path(namespace, name)]
	if entry == nil {
		return
	}

	delete(entry.data, key)
	delete(entry.binaryData, key)
	s.publish(namespace, name, entry)
	s.sendState("MODIFIED", namespace, name, s.docs[path(namespace, name)])
}

// DeleteConfigMap deletes the ConfigMap: it is answered 404.
func (s *Server) DeleteConfigMap(namespace, name string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry := s.maps[path(namespace, name)]
	if entry != nil {
		// the deletion has a version of its own, later than every write
		s.publish(namespace, name, entry)
		s.sendState("DELETED", namespace, name, s.docs[path(namespace, name)])
	}

	delete(s.maps, path(namespace, name))
	delete(s.docs, path(namespace, name))
	s.Server.Delete(path(namespace, name))
}

// ResourceVersion returns the resourceVersion of the ConfigMap, empty when it does not exist.
func (s *Server) ResourceVersion(namespace, name string) string {
	s.mu.Lock()
	defer s.mu.Unlock()

	if entry := s.maps[path(namespace, name)]; entry != nil {
		return entry.resourceVersion
	}

	return ""
}

// SkipVersions makes the next write get a resourceVersion that is n later than the last one: the cluster holds other
// objects, so the versions of one ConfigMap jump. A test uses it to make a bookmark that is far ahead.
func (s *Server) SkipVersions(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.version += n
}

// SetVersion gives the ConfigMap that resourceVersion, which may be lower than the last one (a replica that is behind,
// a restored etcd): the same object, the same uid, no event. It does nothing for a ConfigMap that is not there.
func (s *Server) SetVersion(namespace, name string, version int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	entry := s.maps[path(namespace, name)]
	if entry == nil {
		return
	}

	entry.resourceVersion = strconv.Itoa(version)
	s.render(namespace, name, entry)
}

// ErrorFrames makes every new watch stream start with an ERROR event of that code (500, 504, 404 ...) and end: the
// request is answered 200, the failure is in the stream. Zero ends it.
func (s *Server) ErrorFrames(code int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.streamError = code
}

// FailResume makes the server answer the watch requests that carry a resourceVersion with the status (504 is the
// answer of a version that is too large); a watch without one is served. Zero ends it.
func (s *Server) FailResume(status int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.resumeFailing = status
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
	namespace, name, watching := watchTarget(r)
	refused := s.watchRefusal(r, watching)
	known := s.maps[key] != nil
	hold, stall, doc := s.hold, s.stall, s.docs[key]
	s.mu.Unlock()

	switch {
	case s.gate.Answered(w):
	case s.gate.Token() != "" && token != "Bearer "+s.gate.Token():
		status(w, http.StatusUnauthorized, "Unauthorized", token)
	case failing != 0:
		status(w, failing, http.StatusText(failing), token)
	case refused != 0:
		status(w, refused, http.StatusText(refused), token)
	case watching:
		s.serveWatch(w, r, namespace, name)
	case r.Method != http.MethodGet:
		status(w, http.StatusMethodNotAllowed, "MethodNotAllowed", token)
	case !known:
		status(w, http.StatusNotFound, "NotFound", token)
	default:
		s.answer(w, r, hold, stall, doc)
	}
}

// publish stores the document of the ConfigMap, with a new resourceVersion. The caller holds the lock.
func (s *Server) publish(namespace, name string, entry *state) {
	s.version++
	entry.resourceVersion = strconv.Itoa(s.version)

	s.render(namespace, name, entry)
}

// render stores the document of the ConfigMap as it is now. The caller holds the lock.
func (s *Server) render(namespace, name string, entry *state) {
	doc, err := json.Marshal(configMapDoc{
		Kind: "ConfigMap", APIVersion: "v1", Data: entry.data, BinaryData: entry.binaryData,
		Metadata: metadata{
			Name: name, Namespace: namespace, UID: entry.uid, ResourceVersion: entry.resourceVersion,
			Created: entry.created.UTC().Format(time.RFC3339),
		},
	}, jsonkit.Wire())
	if err != nil {
		return // the document holds strings and byte slices only: it always encodes
	}

	s.docs[path(namespace, name)] = doc
	s.Server.Put(path(namespace, name), doc)
}

// status writes the Status document of a failure. The message echoes the Authorization header of the request, as a
// careless proxy may: a client that quotes the message of a failed answer would leak the token.
func status(w http.ResponseWriter, code int, reason, echo string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)

	body, err := json.Marshal(statusDoc{
		Kind:       "Status",
		APIVersion: "v1",
		Status:     statusFailure,
		Message:    reason + " " + echo,
		Reason:     reason,
		Code:       code,
	}, jsonkit.Wire())
	if err == nil { // the document holds strings and an integer only: it always encodes
		_, err = w.Write(body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)

			return
		}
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

	_, err := w.Write(doc[:len(doc)/2])
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)

		return
	}

	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}

	if stall(r.Context()) == nil {
		_, err = w.Write(doc[len(doc)/2:])
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)

			return
		}
	}
}
