// Package dynamofake is a fake of the DynamoDB service for the tests of the DynamoDB flag source: an HTTP server on a
// loopback port that speaks the JSON protocol of the service and answers Scan from tables it keeps in memory, a page at
// a time. It can refuse a request by a script (a status and an error code), check the access key of the signature, and
// it records the requests. What it models is from the documentation of the protocol and the behaviour of the Go client;
// it is no DynamoDB: the docker tests of the flag source run an emulator.
package dynamofake

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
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
	accessKey string
	failures  []Failure
	requests  []Request
	pageSize  int
	mu        sync.Mutex
}

// New starts a fake and stops it when the test ends. The listener is open from the start.
func New(t testing.TB) *Server {
	t.Helper()

	fake := &Server{tables: map[string][]jsontext.Value{}, pageSize: DefaultPageSize}
	fake.srv = httptest.NewServer(http.HandlerFunc(fake.serve))
	t.Cleanup(fake.srv.Close)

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

// Requests are the requests seen so far, in order.
func (s *Server) Requests() []Request {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]Request(nil), s.requests...)
}

type scanInput struct {
	Start          map[string]jsontext.Value `json:"ExclusiveStartKey"`
	Table          string                    `json:"TableName"`
	ConsistentRead bool                      `json:"ConsistentRead"`
}

type scanOutput struct {
	Last  map[string]jsontext.Value `json:"LastEvaluatedKey,omitempty"`
	Items []jsontext.Value          `json:"Items"`
	Count int                       `json:"Count"`
}

var accessKeyRE = regexp.MustCompile(accessKeyPattern)

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRequestBytes)

	var in scanInput

	target := r.Header.Get("X-Amz-Target")

	err := json.UnmarshalRead(r.Body, &in)
	if err != nil || target != scanTarget {
		writeError(w, Failure{Status: http.StatusBadRequest, Code: codeValidation, Message: messageValidation})

		return
	}

	key := ""
	if match := accessKeyRE.FindStringSubmatch(r.Header.Get("Authorization")); match != nil {
		key = match[1]
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.requests = append(s.requests, Request{
		Target: target, Table: in.Table, AccessKey: key, ConsistentRead: in.ConsistentRead, Continued: len(in.Start) > 0,
	})

	switch {
	case len(s.failures) > 0:
		failure := s.failures[0]
		s.failures = s.failures[1:]
		writeError(w, failure)
	case s.accessKey != "" && key != s.accessKey:
		writeError(w, Failure{Status: http.StatusBadRequest, Code: codeUnrecognized, Message: messageForbidden})
	default:
		s.scan(w, &in)
	}
}

// scan answers one page of the table from the cursor of the request.
func (s *Server) scan(w http.ResponseWriter, in *scanInput) {
	items, found := s.tables[in.Table]
	if !found {
		writeError(w, Failure{
			Status: http.StatusBadRequest, Code: codeNotFound, Message: strings.Replace(messageNotFound, "%s", in.Table, 1),
		})

		return
	}

	from := 0

	if cursor, has := in.Start[cursorField]; has {
		var typed struct {
			N string `json:"N"`
		}

		if json.Unmarshal(cursor, &typed) != nil {
			writeError(w, Failure{Status: http.StatusBadRequest, Code: codeValidation, Message: messageValidation})

			return
		}

		from, _ = strconv.Atoi(typed.N)
	}

	from = min(max(from, 0), len(items))
	to := min(from+s.pageSize, len(items))
	out := scanOutput{Items: items[from:to], Count: to - from}

	if to < len(items) {
		out.Last = map[string]jsontext.Value{cursorField: jsontext.Value(`{"N":"` + strconv.Itoa(to) + `"}`)}
	}

	w.Header().Set("Content-Type", "application/x-amz-json-1.0")

	_ = json.MarshalWrite(w, &out)
}

func writeError(w http.ResponseWriter, failure Failure) {
	w.Header().Set("Content-Type", "application/x-amz-json-1.0")
	w.WriteHeader(failure.Status)

	_ = json.MarshalWrite(w, map[string]string{"__type": typePrefix + failure.Code, "message": failure.Message})
}
