package kubefake

import (
	"encoding/json/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// The watch of the fake: GET /api/v1/namespaces/<namespace>/configmaps?watch=true&fieldSelector=metadata.name=<name>,
// answered with a stream of one JSON event for each line, as the API server does (type ADDED, MODIFIED, DELETED,
// BOOKMARK or ERROR, and the object). Without a resourceVersion the stream starts with an ADDED event of the current
// state; with one older than the ConfigMap it starts with a MODIFIED event of the current state (the real server
// replays each change since: the fake collapses them). The writes of the test (Create, SetKey, RemoveKey,
// DeleteConfigMap) send their event to every open stream of that ConfigMap. The fake does not check RBAC.

// watchStream is one open stream: the events wait in its queue until the handler writes them.
type watchStream struct {
	wake      chan struct{}
	namespace string
	name      string
	queue     [][]byte
	mu        sync.Mutex
	closed    bool
}

func (w *watchStream) push(line []byte) {
	w.mu.Lock()
	if !w.closed { // nothing follows the last frame of a stream
		w.queue = append(w.queue, line)
	}
	w.mu.Unlock()

	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// finish queues the last frame of the stream and closes it in one step: no frame can come between the two.
func (w *watchStream) finish(line []byte) {
	w.mu.Lock()
	if !w.closed {
		w.queue = append(w.queue, line)
	}

	w.closed = true
	w.mu.Unlock()

	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *watchStream) end() {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()

	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// take returns the queued lines, and whether the stream is to end after them.
func (w *watchStream) take() ([][]byte, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()

	lines := w.queue
	w.queue = nil

	return lines, w.closed
}

// eventLine is one event of the stream.
func eventLine(kind string, object []byte) []byte {
	return append(append([]byte(`{"type":"`+kind+`","object":`), object...), '}', '\n')
}

// WatchOpened delivers one value each time a stream is open and registered, so that a test writes after it. The
// channel holds 64 values.
func (s *Server) WatchOpened() <-chan struct{} { return s.opened }

// Watches returns the number of open streams.
func (s *Server) Watches() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.streams)
}

// FailWatch makes the server answer every watch request with the status (403, 500, ...) while other requests are
// served; zero ends it.
func (s *Server) FailWatch(status int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.watchFailing = status
}

// ExpireNext makes the next watch request that carries a resourceVersion get an ERROR event with the status 410 (the
// version is too old) and nothing else, as the API server answers a version that it has compacted.
func (s *Server) ExpireNext() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.expire = true
}

// CloseWatches ends every open stream, as a server does at the end of the time of a watch.
func (s *Server) CloseWatches() {
	s.mu.Lock()
	streams := append([]*watchStream(nil), s.streams...)
	s.mu.Unlock()

	for _, stream := range streams {
		stream.end()
	}
}

// Emit sends an event of the test to every open stream of the ConfigMap: kind is ADDED, MODIFIED, DELETED or BOOKMARK,
// and the object has that resourceVersion (and data, when not nil). It sets no state of the ConfigMap: it is how a test
// makes a late or an out of order event.
func (s *Server) Emit(namespace, name, kind, resourceVersion string, data map[string]string) {
	doc := encode(configMapDoc{
		Kind: "ConfigMap", APIVersion: "v1", Data: data,
		Metadata: metadata{Name: name, Namespace: namespace, ResourceVersion: resourceVersion},
	})

	s.mu.Lock()
	s.broadcast(namespace, name, eventLine(kind, doc))
	s.mu.Unlock()
}

// EmitError sends an ERROR event with a Status of that code to every open stream of the ConfigMap, and ends them.
func (s *Server) EmitError(namespace, name string, code int) {
	line := errorLine(code, "a watch error")

	s.mu.Lock()
	defer s.mu.Unlock()

	for _, stream := range s.streams {
		if stream.namespace == namespace && stream.name == name {
			stream.finish(line)
		}
	}
}

// broadcast queues the line on every stream of the ConfigMap. The caller holds the lock.
func (s *Server) broadcast(namespace, name string, line []byte) {
	for _, stream := range s.streams {
		if stream.namespace == namespace && stream.name == name {
			stream.push(line)
		}
	}
}

// sendState queues the event of a state that was just published. The caller holds the lock.
func (s *Server) sendState(kind, namespace, name string, doc []byte) {
	s.broadcast(namespace, name, eventLine(kind, doc))
}

// watchTarget reads the ConfigMap that a watch request names: the namespace of the path and the name of the field
// selector; ok is false for another request.
func watchTarget(r *http.Request) (string, string, bool) {
	if r.Method != http.MethodGet || r.URL.Query().Get("watch") != "true" {
		return "", "", false
	}

	parts := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if len(parts) != 5 || parts[0] != "api" || parts[1] != "v1" || parts[2] != "namespaces" ||
		parts[4] != "configmaps" {
		return "", "", false
	}

	name, found := strings.CutPrefix(r.URL.Query().Get("fieldSelector"), "metadata.name=")

	return parts[3], name, found
}

// watchRefusal is the status that a watch request is refused with, zero for none. The caller holds the lock.
func (s *Server) watchRefusal(r *http.Request, watching bool) int {
	switch {
	case !watching:
		return 0
	case s.resumeFailing != 0 && r.URL.Query().Get("resourceVersion") != "":
		return s.resumeFailing
	}

	return s.watchFailing
}

// serveWatch answers a watch request: it registers the stream, tells the test, and writes the events until the client
// goes or the stream ends.
func (s *Server) serveWatch(w http.ResponseWriter, r *http.Request, namespace, name string) {
	stream := &watchStream{wake: make(chan struct{}, 1), namespace: namespace, name: name}

	// the first event and the registration are one step: a write that comes next is sent to the stream
	s.mu.Lock()

	expire := s.expire && r.URL.Query().Get("resourceVersion") != ""

	switch {
	case s.streamError != 0:
		stream.queue = append(stream.queue, errorLine(s.streamError, "a watch error"))
		stream.closed = true
	case expire:
		s.expire = false // consumed here only: another error frame that wins leaves it for the next resume

		stream.queue = append(stream.queue, errorLine(http.StatusGone, "too old resource version"))
		stream.closed = true
	default:
		s.initial(stream, r.URL.Query())
	}

	s.streams = append(s.streams, stream)
	s.mu.Unlock()

	defer s.drop(stream)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	flush(w)

	select {
	case s.opened <- struct{}{}:
	default:
	}

	for {
		lines, done := stream.take()
		for _, line := range lines {
			_, err := w.Write(line)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)

				return
			}
		}

		flush(w)

		if done {
			return
		}

		select {
		case <-r.Context().Done():
			return
		case <-stream.wake:
		}
	}
}

func flush(w http.ResponseWriter) {
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (s *Server) drop(stream *watchStream) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for i, one := range s.streams {
		if one == stream {
			s.streams = append(s.streams[:i], s.streams[i+1:]...)

			return
		}
	}
}

// initial queues the first event of a stream: the current state, as ADDED without a resourceVersion, or as MODIFIED
// when the ConfigMap is newer than the version of the request. The caller holds the lock.
func (s *Server) initial(stream *watchStream, query url.Values) {
	doc := s.docs[path(stream.namespace, stream.name)]
	entry := s.maps[path(stream.namespace, stream.name)]

	if doc == nil || entry == nil {
		return
	}

	since := query.Get("resourceVersion")
	if since == "" {
		stream.queue = append(stream.queue, eventLine("ADDED", doc))

		return
	}

	have, errHave := strconv.Atoi(entry.resourceVersion)
	asked, errAsked := strconv.Atoi(since)

	if errHave == nil && errAsked == nil && have > asked {
		stream.queue = append(stream.queue, eventLine("MODIFIED", doc))
	}
}

// errorLine is the ERROR event of a status.
func errorLine(code int, message string) []byte {
	return eventLine("ERROR", encode(statusDoc{
		Kind: kindStatus, APIVersion: "v1", Status: statusFailure, Reason: http.StatusText(code), Code: code,
		Message: message,
	}))
}

// encode is the JSON of a document that holds strings and numbers only: it always encodes. A failure would show in
// the stream as a document with the error text, never as an empty one.
func encode(doc any) []byte {
	out, err := json.Marshal(doc, jsonkit.Wire())
	if err != nil {
		return []byte(`{"error":` + strconv.Quote(err.Error()) + `}`)
	}

	return out
}
