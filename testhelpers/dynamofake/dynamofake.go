// Package dynamofake is a fake of the DynamoDB service for the tests of the DynamoDB flag source: an HTTP server on a
// loopback port that speaks the JSON protocol of the service and answers Scan from tables it keeps in memory, a page at
// a time. It can refuse a request by a script (a status and an error code), check the access key of the signature, and
// it records the requests. What it models is from the documentation of the protocol and the behaviour of the Go client;
// it is no DynamoDB: the docker tests of the flag source run an emulator.
package dynamofake

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	scanTarget = "DynamoDB_20120810.Scan"
	typePrefix = "com.amazonaws.dynamodb.v20120810#"

	// DefaultPageSize is the number of items of a page of Scan unless [Server.SetPageSize] says otherwise.
	DefaultPageSize = 100

	// The codes the fake answers with by itself.
	codeNotFound      = "ResourceNotFoundException"
	codeUnrecognized  = "UnrecognizedClientException"
	codeValidation    = "ValidationException"
	cursorField       = "fakeCursor"
	maxRequestBytes   = 1 << 20
	accessKeyPattern  = `Credential=([^/]+)/`
	messageNotFound   = "Requested resource not found: Table: %s not found"
	messageForbidden  = "The security token included in the request is invalid."
	messageValidation = "The request is not valid"
)

// Request is what the fake saw of one request.
type Request struct {
	// Target is the operation, for example DynamoDB_20120810.Scan.
	Target string
	// Table is the table of the request.
	Table string
	// AccessKey is the access key id of the signature, empty for an unsigned request.
	AccessKey string
	// ConsistentRead is the setting of the request.
	ConsistentRead bool
	// Continued tells that the request asks for a page after the first.
	Continued bool
}

// Failure is a scripted refusal: the status, the error code of the service and its message.
type Failure struct {
	Code    string
	Message string
	Status  int
}

// Server is a fake DynamoDB service. All its methods are safe for concurrent use.
type Server struct {
	srv       *httptest.Server
	tables    map[string][]jsontext.Value
	endless   map[string]bool
	accessKey string
	failures  []Failure
	requests  []Request
	waiting   []waiter
	pageSize  int
	stallFrom int
	mu        sync.Mutex
}

// waiter is a channel that is closed when the fake has seen at least count requests.
type waiter struct {
	reached chan struct{}
	count   int
}

// New starts a fake and stops it when the test ends. The listener is open from the start.
func New(tb testing.TB) *Server {
	tb.Helper()

	fake := &Server{tables: map[string][]jsontext.Value{}, endless: map[string]bool{}, pageSize: DefaultPageSize}
	fake.srv = httptest.NewServer(http.HandlerFunc(fake.serve))
	tb.Cleanup(fake.srv.Close)

	return fake
}

// URL is the endpoint of the service.
func (s *Server) URL() string { return s.srv.URL }

// SetTable creates the table, or replaces its items. An item is the JSON of its attributes in the typed form of the
// service, for example {"flag":{"S":"a"},"on":{"BOOL":true}}. The items are kept, and answered, in the order given.
func (s *Server) SetTable(name string, items ...string) {
	values := make([]jsontext.Value, 0, len(items))
	for _, item := range items {
		values = append(values, jsontext.Value(item))
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.tables[name] = values
}

// DeleteTable removes the table.
func (s *Server) DeleteTable(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.tables, name)
}

// SetPageSize sets the number of items of a page of Scan.
func (s *Server) SetPageSize(size int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.pageSize = size
}

// StallFrom makes the fake hold the answer of the nth request and of every later one (counted from 1): it sends the
// status and the headers and then no body, until the client gives up. Zero turns it off.
func (s *Server) StallFrom(request int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.stallFrom = request
}

// SetEndless makes Scan of the table answer without end: pages with no item and a cursor for the next one.
func (s *Server) SetEndless(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.endless[name] = true
}

// RequireAccessKey makes the fake refuse a request that is not signed with the access key id.
func (s *Server) RequireAccessKey(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.accessKey = key
}

// Fail scripts the answers of the next requests, in order: each request takes the first failure that is left.
func (s *Server) Fail(failures ...Failure) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.failures = append(s.failures, failures...)
}

// Reached returns a channel that is closed once the fake has seen count requests (counted from 1), the one that makes
// the count included. It is closed at once when the fake has seen them already. A test waits on it instead of on the
// clock.
func (s *Server) Reached(count int) <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()

	reached := make(chan struct{})
	if len(s.requests) >= count {
		close(reached)

		return reached
	}

	s.waiting = append(s.waiting, waiter{count: count, reached: reached})

	return reached
}

// Requests are the requests seen so far, in order.
func (s *Server) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]Request(nil), s.requests...)
}

// release closes the channels of the waiters whose count of requests is reached. The caller holds the lock.
func (s *Server) release() {
	kept := s.waiting[:0]

	for _, wait := range s.waiting {
		if len(s.requests) >= wait.count {
			close(wait.reached)

			continue
		}

		kept = append(kept, wait)
	}

	s.waiting = kept
}

// scanInput is the part of a Scan request that the fake reads.
type scanInput struct {
	start          map[string]jsontext.Value
	table          string
	consistentRead bool
}

// parseScan reads the body of a request into the part of it that the fake uses.
func parseScan(body io.Reader) (scanInput, bool) {
	var fields map[string]jsontext.Value

	var input scanInput

	if json.UnmarshalRead(body, &fields, jsonkit.Lenient()) != nil {
		return input, false
	}

	for name, target := range map[string]any{
		"TableName": &input.table, "ConsistentRead": &input.consistentRead, "ExclusiveStartKey": &input.start,
	} {
		raw, has := fields[name]
		if has && json.Unmarshal(raw, target, jsonkit.Lenient()) != nil {
			return input, false
		}
	}

	return input, true
}

var accessKeyRE = regexp.MustCompile(accessKeyPattern)

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)

	target := r.Header.Get("X-Amz-Target")

	input, valid := parseScan(r.Body)
	if !valid || target != scanTarget {
		writeError(w, Failure{Status: http.StatusBadRequest, Code: codeValidation, Message: messageValidation})

		return
	}

	key := ""
	if match := accessKeyRE.FindStringSubmatch(r.Header.Get("Authorization")); match != nil {
		key = match[1]
	}

	s.mu.Lock()

	s.requests = append(s.requests, Request{
		Target: target, Table: input.table, AccessKey: key, ConsistentRead: input.consistentRead,
		Continued: len(input.start) > 0,
	})
	s.release()

	stall := s.stallFrom > 0 && len(s.requests) >= s.stallFrom

	if stall {
		s.mu.Unlock()
		stallAnswer(w, r)

		return
	}

	defer s.mu.Unlock()

	switch {
	case len(s.failures) > 0:
		failure := s.failures[0]
		s.failures = s.failures[1:]

		writeError(w, failure)
	case s.accessKey != "" && key != s.accessKey:
		writeError(w, Failure{Status: http.StatusBadRequest, Code: codeUnrecognized, Message: messageForbidden})
	default:
		s.scan(w, &input)
	}
}

// stallAnswer sends the headers and holds the body until the client is gone.
func stallAnswer(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	w.WriteHeader(http.StatusOK)

	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}

	<-r.Context().Done()
}

// scan answers one page of the table from the cursor of the request.
func (s *Server) scan(w http.ResponseWriter, input *scanInput) {
	items, found := s.tables[input.table]
	if !found {
		writeError(w, Failure{
			Status: http.StatusBadRequest, Code: codeNotFound,
			Message: strings.Replace(messageNotFound, "%s", input.table, 1),
		})

		return
	}

	from := 0

	if cursor, has := input.start[cursorField]; has {
		var typed map[string]string

		if json.Unmarshal(cursor, &typed, jsonkit.Lenient()) != nil {
			writeError(w, Failure{Status: http.StatusBadRequest, Code: codeValidation, Message: messageValidation})

			return
		}

		from, _ = strconv.Atoi(typed["N"])
	}

	if s.endless[input.table] {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")

		_ = json.MarshalWrite(w, map[string]any{
			"Items": []string{}, "Count": 0,
			"LastEvaluatedKey": map[string]jsontext.Value{cursorField: jsontext.Value(`{"N":"1"}`)},
		}, jsonkit.Wire())

		return
	}

	from = min(max(from, 0), len(items))
	to := min(from+s.pageSize, len(items))
	out := map[string]any{"Items": items[from:to], "Count": to - from}

	if to < len(items) {
		out["LastEvaluatedKey"] = map[string]jsontext.Value{
			cursorField: jsontext.Value(`{"N":"` + strconv.Itoa(to) + `"}`),
		}
	}

	w.Header().Set("Content-Type", "application/x-amz-json-1.0")

	_ = json.MarshalWrite(w, out, jsonkit.Wire())
}

func writeError(w http.ResponseWriter, failure Failure) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	w.WriteHeader(failure.Status)

	_ = json.MarshalWrite(
		w,
		map[string]string{"__type": typePrefix + failure.Code, "message": failure.Message},
		jsonkit.Wire(),
	)
}

// Transport is the HTTP transport for the clients that talk to a fake. It sends each request body from a copy of its
// own. Without it, a held answer can fail a request by chance: the AWS SDK closes the body of a request as soon as the
// answer starts, and the Go client, which may still be writing the end of the body (it copies it twice, the second
// time to find extra bytes), then fails the write, closes the connection and so cuts the answer that is being read
// ("use of closed network connection"). A real service answers later than the client needs to finish the write, and
// the SDK retries such a failure; a fake that answers at once, with a test that allows one attempt, needs this
// transport. The connections are closed when the test ends.
func Transport(tb testing.TB) http.RoundTripper {
	tb.Helper()

	transport := &http.Transport{}
	tb.Cleanup(transport.CloseIdleConnections)

	return copyBody{next: transport}
}

// copyBody sends a request with a body of its own.
type copyBody struct {
	next *http.Transport
}

// RoundTrip reads the body of the request and sends the request with a copy of it.
func (c copyBody) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body == nil || req.Body == http.NoBody {
		return c.send(req)
	}

	body, err := boundedio.Read(req.Body, maxRequestBytes)
	_ = req.Body.Close()

	if err != nil {
		return nil, fmt.Errorf("dynamofake: read the request body: %w", err)
	}

	own := req.Clone(req.Context())
	own.Body = io.NopCloser(bytes.NewReader(body))
	own.ContentLength = int64(len(body))

	return c.send(own)
}

// CloseIdleConnections closes the idle connections of the transport, which the connection factory calls when it drops a
// connection.
func (c copyBody) CloseIdleConnections() {
	c.next.CloseIdleConnections()
}

// send passes the request on.
func (c copyBody) send(req *http.Request) (*http.Response, error) {
	resp, err := c.next.RoundTrip(req)
	if err != nil {
		return nil, fmt.Errorf("dynamofake: %w", err)
	}

	return resp, nil
}
