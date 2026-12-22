// Package dynamofake is a fake of the DynamoDB service for the tests of the DynamoDB flag source: an HTTP server on
// a loopback port that speaks the JSON protocol of the service and answers Scan from tables it keeps in memory, a
// page at a time. A keyed table (see [Server.CreateTable]) also answers Query on the table and on its global
// secondary indexes and BatchGetItem, and can make its indexes trail its writes ([Server.SetIndexLag]).
// Every answer has a Date header that a test sets ([Server.SetDate]). It can refuse a request by a script (a status
// and an error code), check the access key of the signature, and it records the requests. What it models is from the
// documentation of the protocol and the behaviour of the Go client; it is no DynamoDB: the docker tests of the flag
// source run an emulator.
package dynamofake

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	scanTarget  = "DynamoDB_20120810.Scan"
	queryTarget = "DynamoDB_20120810.Query"
	batchTarget = "DynamoDB_20120810.BatchGetItem"
	typePrefix  = "com.amazonaws.dynamodb.v20120810#"

	// DefaultPageSize is the number of items of a page of Scan unless [Server.SetPageSize] says otherwise.
	DefaultPageSize = 100

	// The codes the fake answers with by itself.
	codeNotFound      = "ResourceNotFoundException"
	codeUnrecognized  = "UnrecognizedClientException"
	codeValidation    = "ValidationException"
	cursorField       = "fakeCursor"
	fieldCount        = "Count"
	fieldItems        = "Items"
	maxRequestBytes   = 1 << 20
	accessKeyPattern  = `Credential=([^/]+)/`
	messageNotFound   = "Requested resource not found: Table: %s not found"
	messageForbidden  = "The security token included in the request is invalid."
	messageValidation = "The request is not valid"
)

var _ http.Handler = (*Server)(nil)

var accessKeyRE = regexp.MustCompile(accessKeyPattern)

// Request is what the fake saw of one request.
type Request struct {
	// Target is the operation, for example DynamoDB_20120810.Scan.
	Target string
	// Table is the table of the request.
	Table string
	// AccessKey is the access key id of the signature, empty for an unsigned request.
	AccessKey string
	// Index is the index a Query reads, empty for the table.
	Index string
	// Keys is the number of keys of a BatchGetItem, over all its tables (a test asserts the chunks of 100).
	Keys int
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

// apiError is a [Failure] as an error, for the code that finds a refusal and returns it.
type apiError struct{ Failure }

// Server is a fake DynamoDB service. All its methods are safe for concurrent use.
type Server struct {
	srv        *httptest.Server
	tables     map[string][]jsontext.Value
	keyed      map[string]*keyedTable
	endless    map[string]bool
	accessKey  string
	failures   []Failure
	requests   []Request
	waiting    []waiter
	date       atomic.Int64
	pageSize   int
	pageItems  int
	stallFrom  int
	indexLag   int
	leaveKeys  int
	leaveCalls int
	mu         sync.Mutex
}

// waiter is a channel that is closed when the fake has seen at least count requests.
type waiter struct {
	reached chan struct{}
	count   int
}

// input is the part of a request that the fake reads, whatever the operation.
type input struct {
	Limit                     *int
	Key                       map[string]jsontext.Value
	ExpressionAttributeNames  map[string]string
	ExpressionAttributeValues map[string]jsontext.Value
	RequestItems              map[string]batchTable
	ScanIndexForward          *bool
	ExclusiveStartKey         map[string]jsontext.Value
	TableName                 string
	KeyConditionExpression    string
	ProjectionExpression      string
	FilterExpression          string
	Select                    string
	IndexName                 string
	ConsistentRead            bool
}

// copyBody sends a request with a body of its own.
type copyBody struct {
	next *http.Transport
}

// Error is the code and the message of the refusal.
func (e apiError) Error() string { return e.Code + ": " + e.Message }

// NewHandler returns a fake DynamoDB service with no listener, for tests that route through an in-memory transport.
func NewHandler() *Server {
	fake := &Server{
		tables: map[string][]jsontext.Value{}, keyed: map[string]*keyedTable{}, endless: map[string]bool{},
		pageSize: DefaultPageSize, pageItems: defaultPageItems,
	}
	fake.date.Store(time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC).UnixNano())

	return fake
}

// New starts a fake and stops it when the test ends. The listener is open from the start.
func New(tb testing.TB) *Server {
	tb.Helper()

	fake := NewHandler()
	fake.srv = httptest.NewServer(fake)
	tb.Cleanup(fake.srv.Close)

	return fake
}

// ServeHTTP serves one DynamoDB request.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.serve(w, r) }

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

	delete(s.keyed, name)

	s.tables[name] = values
}

// DeleteTable removes the table, plain or keyed, with the writes that wait for its indexes.
func (s *Server) DeleteTable(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.tables, name)
	delete(s.keyed, name)
}

// SetPageSize sets the number of items of a page of Scan (Query has [Server.SetPageItems]).
func (s *Server) SetPageSize(size int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.pageSize = size
}

// SetPageItems sets the most items one Query answers before it names the next key. It stands in for the 1 MB limit of
// the service: a test that needs a Query to page sets it small. The default is 1,000, which a test of a few items does
// not reach. A Query that matches exactly this many items ends with no next key (the service ends a page by size, and
// a page that ends with the last item has none either). [Server.SetPageSize] is the page of Scan and is not this.
func (s *Server) SetPageItems(items int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.pageItems = items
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

// SetDate sets the time of the Date header that every answer carries, from the next answer on. The start is 2026-01-01
// 00:00:00 UTC. A client that reads the clock of the store reads it from this header.
func (s *Server) SetDate(at time.Time) { s.date.Store(at.UnixNano()) }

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

// parseInput reads the body of a request into the part of it that the fake uses.
func parseInput(body io.Reader) (input, bool) {
	var req input

	return req, json.UnmarshalRead(body, &req, jsonkit.Lenient()) == nil
}

// keyCount is the number of keys of a BatchGetItem.
func (req *input) keyCount() int {
	count := 0
	for _, spec := range req.RequestItems {
		count += len(spec.Keys)
	}

	return count
}

// batchConsistent tells that a table of a BatchGetItem asks for a consistent read.
func (req *input) batchConsistent() bool {
	for _, spec := range req.RequestItems {
		if spec.ConsistentRead {
			return true
		}
	}

	return false
}

// stamp sets the headers of every answer: the type and the Date of the fake.
func (s *Server) stamp(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	w.Header().Set("Date", time.Unix(0, s.date.Load()).UTC().Format(http.TimeFormat))
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)

	target := r.Header.Get("X-Amz-Target")

	req, valid := parseInput(r.Body)
	if !valid || !slices.Contains([]string{scanTarget, queryTarget, batchTarget}, target) {
		s.writeError(w, Failure{Status: http.StatusBadRequest, Code: codeValidation, Message: messageValidation})

		return
	}

	key := ""
	if match := accessKeyRE.FindStringSubmatch(r.Header.Get("Authorization")); match != nil {
		key = match[1]
	}

	s.mu.Lock()

	s.requests = append(s.requests, Request{
		Target:         target,
		Table:          req.TableName,
		AccessKey:      key,
		ConsistentRead: req.ConsistentRead || req.batchConsistent(),
		Continued:      len(req.ExclusiveStartKey) > 0,
		Index:          req.IndexName,
		Keys:           req.keyCount(),
	})
	s.release()

	stall := s.stallFrom > 0 && len(s.requests) >= s.stallFrom

	if stall {
		s.mu.Unlock()
		s.stallAnswer(w, r)

		return
	}

	defer s.mu.Unlock()

	switch {
	case len(s.failures) > 0:
		failure := s.failures[0]
		s.failures = s.failures[1:]

		s.writeError(w, failure)
	case s.accessKey != "" && key != s.accessKey:
		s.writeError(w, Failure{Status: http.StatusBadRequest, Code: codeUnrecognized, Message: messageForbidden})
	case target == scanTarget:
		s.scan(w, &req)
	default:
		s.operate(w, target, &req)
	}
}

// operate answers an operation on keyed tables.
func (s *Server) operate(w http.ResponseWriter, target string, req *input) {
	var (
		out any
		err error
	)

	switch target {
	case queryTarget:
		out, err = s.query(req)
	default:
		out, err = s.batchGet(req)
	}

	if err != nil {
		refusal, ok := errors.AsType[apiError](err)
		if !ok {
			refusal = apiError{Failure{Status: http.StatusInternalServerError, Code: "InternalServerError",
				Message: err.Error()}}
		}

		s.writeError(w, refusal.Failure)

		return
	}

	s.stamp(w)

	s.writeJSON(w, out)
}

// stallAnswer sends the headers and holds the body until the client is gone.
func (s *Server) stallAnswer(w http.ResponseWriter, r *http.Request) {
	s.stamp(w)
	w.WriteHeader(http.StatusOK)

	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}

	<-r.Context().Done()
}

// notFound is the refusal for a table that does not exist.
func notFound(table string) apiError {
	return apiError{Failure{
		Status: http.StatusBadRequest, Code: codeNotFound,
		Message: strings.Replace(messageNotFound, "%s", table, 1),
	}}
}

// scan answers one page of the table from the cursor of the request.
func (s *Server) scan(w http.ResponseWriter, input *input) {
	items, found := s.tables[input.TableName]
	if keyed, has := s.keyed[input.TableName]; has {
		items, found = keyed.raws(), true
	}

	if !found {
		s.writeError(w, notFound(input.TableName).Failure)

		return
	}

	from := 0

	if cursor, has := input.ExclusiveStartKey[cursorField]; has {
		var typed map[string]string

		if json.Unmarshal(cursor, &typed, jsonkit.Lenient()) != nil {
			s.writeError(w, Failure{Status: http.StatusBadRequest, Code: codeValidation, Message: messageValidation})

			return
		}

		//nolint:errcheck // test fake parses/encodes controlled fixture input
		from, _ = strconv.Atoi(typed["N"])
	}

	if s.endless[input.TableName] {
		s.stamp(w)

		s.writeJSON(w, map[string]any{
			fieldItems: []string{}, fieldCount: 0,
			"LastEvaluatedKey": map[string]jsontext.Value{cursorField: jsontext.Value(`{"N":"1"}`)},
		})

		return
	}

	from = min(max(from, 0), len(items))
	to := min(from+s.pageSize, len(items))
	out := map[string]any{fieldItems: items[from:to], fieldCount: to - from}

	if to < len(items) {
		out["LastEvaluatedKey"] = map[string]jsontext.Value{
			cursorField: jsontext.Value(`{"N":"` + strconv.Itoa(to) + `"}`),
		}
	}

	s.stamp(w)

	s.writeJSON(w, out)
}

func (s *Server) writeError(w http.ResponseWriter, failure Failure) {
	s.stamp(w)
	w.WriteHeader(failure.Status)

	s.writeJSON(w, map[string]string{"__type": typePrefix + failure.Code, "message": failure.Message})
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

// RoundTrip reads the body of the request and sends the request with a copy of it.
func (c copyBody) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body == nil || req.Body == http.NoBody {
		return c.send(req)
	}

	body, err := boundedio.Read(req.Body, maxRequestBytes)
	//nolint:errcheck // best-effort HTTP body close after reading or on error path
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

// writeJSON answers with the JSON of value; a value that cannot be encoded is a failure of the fake, answered as 500.
func (*Server) writeJSON(w http.ResponseWriter, value any) {
	body, err := json.Marshal(value, jsonkit.Wire())
	if err != nil {
		http.Error(w, "the fake could not encode its answer", http.StatusInternalServerError)

		return
	}

	//nolint:errcheck // best-effort write in test fake server
	_, _ = w.Write(body)
}
