package dynamostore_test

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/dynamostore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/dynamokey"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/dynamofake"
	"github.com/blackbirdworks/semaphore/testhelpers/memhttp"
)

const (
	testRegion   = "us-east-1"
	deltaTable   = dynamokey.DefaultTable
	deltaKey     = "flags.json"
	deltaFileKey = table
	bodyLimit    = 1 << 24
	maxBody      = 1 << 24
	targetQuery  = "DynamoDB_20120810.Query"
	targetBatch  = "DynamoDB_20120810.BatchGetItem"
	codeThrottle = "ThrottlingException"
	codeInternal = "InternalServerError"
	codeDenied   = "AccessDeniedException"
)

// The kinds of call a test breaks.
const (
	callFull  = "full"
	callIndex = "index"
	callBatch = "batch"
	callAny   = "any"
)

// fault is a call to refuse: the kind, the status and the error code.
type fault struct {
	kind   string
	code   string
	status int
}

// spyTransport sits between the SDK and the fake: it counts the items the store reads from the table, refuses calls,
// strips the Date header and panics on request, as a test asks.
type spyTransport struct {
	next      http.RoundTripper
	fault     *fault
	gate      atomic.Pointer[answerGate]
	cancel    context.CancelFunc
	cursor    string
	lastKey   jsontext.Value
	prevItems jsontext.Value
	fixed     time.Time
	deadlines []time.Time
	dates     []time.Time
	ended     int
	reads     int
	rewrites  int
	mu        sync.Mutex
	boom      bool
	stripDate bool
	endless   bool
	duplicate bool
}

func (s *spyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	target := req.Header.Get("X-Amz-Target")

	var body []byte

	if req.Body != nil {
		var err error

		body, err = boundedio.Read(req.Body, maxBody)
		if err != nil {
			return nil, fmt.Errorf("read request: %w", err)
		}

		req.Body = io.NopCloser(bytes.NewReader(body))
	}

	kind := callFull

	switch {
	case target == targetBatch:
		kind = callBatch
	case strings.Contains(string(body), `"IndexName"`):
		kind = callIndex
	}

	boom, refuse, cancelled := s.take(kind, req)
	if boom {
		panic("the spy transport was told to panic")
	}

	if cancelled {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"application/x-amz-json-1.0"}},
			Body:       io.NopCloser(strings.NewReader(`{"Items":[],"Count":0,"Responses":{}}`)),
			Request:    req,
		}, nil
	}

	if refuse != nil {
		return &http.Response{
			StatusCode: refuse.status,
			Header:     http.Header{"Content-Type": {"application/x-amz-json-1.0"}},
			Body: io.NopCloser(
				strings.NewReader(`{"__type":"com.amazonaws.dynamodb.v20120810#` + refuse.code + `","message":"x"}`),
			),
			Request: req,
		}, nil
	}

	resp, err := s.next.RoundTrip(req)
	if err != nil {
		if req.Context().Err() != nil {
			s.markEnded()
		}

		return nil, fmt.Errorf("round trip: %w", err)
	}

	answered := s.observe(resp, kind, strings.Contains(string(body), "ExclusiveStartKey"))

	if gate := s.gate.Swap(nil); gate != nil {
		// the table was read; the caller gets the answer when the test lets it
		close(gate.reached)

		select {
		case <-gate.release:
		case <-req.Context().Done():
		}
	}

	return answered, nil
}

// answerGate holds the answer of one call after the table was read: reached is closed when the answer is held, and
// the test closes release to let it through.
type answerGate struct {
	reached chan struct{}
	release chan struct{}
}

// holdNextAnswer holds the answer of the next call that reaches the table (and of no other).
func (s *spyTransport) holdNextAnswer() *answerGate {
	gate := &answerGate{reached: make(chan struct{}), release: make(chan struct{})}
	s.gate.Store(gate)

	return gate
}

func (s *spyTransport) arm(f *fault) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.fault = f
}

func (s *spyTransport) setBoom() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.boom = true
}

func (s *spyTransport) setStripDate(strip bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.stripDate = strip
}

// setCursor makes the next answer of a Query of the kind carry a LastEvaluatedKey (the key of its last item) although
// no item follows: the service does this when a page boundary falls on the end of the data.
func (s *spyTransport) setCursor(kind string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.cursor = kind
}

func (s *spyTransport) cursorsAdded() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.rewrites
}

func (s *spyTransport) itemReads() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.reads
}

// setCanceller makes the spy end the context of the caller (cancel) at the first request and answer it with a success
// and no item: the answer of a call whose body the cancellation cut short.
func (s *spyTransport) setCanceller(cancel context.CancelFunc) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.cancel = cancel
}

// setEndless makes every Query answer of the kind carry a LastEvaluatedKey, with no item after the first page.
func (s *spyTransport) setEndless(kind string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.cursor, s.endless = kind, true
}

// setDuplicate makes the second page of the next index Query list the items of the first again.
func (s *spyTransport) setDuplicate() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.cursor, s.duplicate = callIndex, true
}

// setFixedDate stamps every answer from now on with this Date, unless setDates gives one.
func (s *spyTransport) setFixedDate(at time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.fixed = at
}

// setDates gives the next answers these Date headers, in order.
func (s *spyTransport) setDates(dates ...time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.dates = dates
}

// deadlinesSeen are the deadlines of the contexts of the requests, in order; the zero time for a request with none.
func (s *spyTransport) deadlinesSeen() []time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]time.Time(nil), s.deadlines...)
}

// endedRequests is the number of requests whose context ended (a deadline or a cancellation) before the answer came.
func (s *spyTransport) endedRequests() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.ended
}

func (s *spyTransport) markEnded() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.ended++
}

// take returns what to do with the request: panic, refuse with a fault, answer a cancelled call, or send.
func (s *spyTransport) take(kind string, req *http.Request) (bool, *fault, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	deadline, _ := req.Context().Deadline()
	s.deadlines = append(s.deadlines, deadline)

	boom := s.boom
	s.boom = false

	if s.cancel != nil {
		s.cancel()

		return boom, nil, true
	}

	if s.fault != nil && (s.fault.kind == kind || s.fault.kind == callAny) {
		return boom, s.fault, false
	}

	return boom, nil, false
}

// observe counts the items of an answer that come from the table and strips the Date header when asked.
func (s *spyTransport) observe(resp *http.Response, kind string, paged bool) *http.Response {
	payload, err := boundedio.Read(resp.Body, maxBody)
	_ = resp.Body.Close()

	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		s.markEnded()
	}

	if err == nil {
		payload = s.withCursor(payload, kind, paged)
		resp.ContentLength = int64(len(payload))
		resp.Header.Del("Content-Length")
	}

	resp.Body = io.NopCloser(bytes.NewReader(payload))

	if err != nil {
		return resp
	}

	var got struct {
		Responses map[string][]jsontext.Value
		Items     []jsontext.Value
	}

	if json.Unmarshal(payload, &got, jsonkit.Lenient()) == nil {
		s.mu.Lock()
		defer s.mu.Unlock()

		if kind == callFull {
			s.reads += len(got.Items)
		}

		for _, items := range got.Responses {
			s.reads += len(items)
		}

		if s.stripDate {
			resp.Header.Del("Date")
		}

		if !s.fixed.IsZero() {
			resp.Header.Set("Date", s.fixed.UTC().Format(http.TimeFormat))
		}

		if len(s.dates) > 0 {
			resp.Header.Set("Date", s.dates[0].UTC().Format(http.TimeFormat))
			s.dates = s.dates[1:]
		}
	}

	return resp
}

// withCursor adds the LastEvaluatedKey that setCursor asked for to the answer, once. The key holds the attributes of
// the key of the table, and the update time for the index.
func (s *spyTransport) withCursor(payload []byte, kind string, paged bool) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()

	again := paged && s.duplicate && s.prevItems != nil && kind == callIndex
	if !again && (s.cursor == "" || s.cursor != kind) {
		return payload
	}

	var answer map[string]jsontext.Value

	var items []map[string]jsontext.Value

	if json.Unmarshal(payload, &answer, jsonkit.Lenient()) != nil ||
		json.Unmarshal(answer["Items"], &items, jsonkit.Lenient()) != nil {
		return payload
	}

	if again {
		answer["Items"], s.prevItems, s.duplicate = s.prevItems, nil, false

		return s.encode(answer, payload)
	}

	lastKey := s.keyOf(items, kind, answer["Items"])
	if lastKey == nil {
		return payload
	}

	answer["LastEvaluatedKey"] = lastKey

	out := s.encode(answer, payload)
	if !s.endless {
		s.cursor = ""
	}

	s.rewrites++

	return out
}

// keyOf is the LastEvaluatedKey for a page: the key of its last item, or the last one seen when the spy is endless and
// the page has no item; nil when there is none. The items of a page are kept for setDuplicate.
func (s *spyTransport) keyOf(items []map[string]jsontext.Value, kind string, raw jsontext.Value) jsontext.Value {
	if len(items) == 0 {
		if s.endless {
			return s.lastKey
		}

		return nil
	}

	attrs := []string{dynamokey.AttrPK, dynamokey.AttrSK}
	if kind == callIndex {
		attrs = append(attrs, dynamokey.AttrUpd)
	}

	last := map[string]jsontext.Value{}
	for _, attr := range attrs {
		last[attr] = items[len(items)-1][attr]
	}

	key, err := json.Marshal(last, jsonkit.Wire())
	if err != nil {
		return nil
	}

	s.lastKey, s.prevItems = key, raw

	return key
}

func (*spyTransport) encode(answer map[string]jsontext.Value, fallback []byte) []byte {
	out, err := json.Marshal(answer, jsonkit.Wire())
	if err != nil {
		return fallback
	}

	return out
}

// direct gives a client that is already built.
type direct struct{ client *dynamodb.Client }

func (d direct) DynamoDB(context.Context, string) (*dynamodb.Client, error) { return d.client, nil }

// deltaEnv is a fake with the single table, a client that goes through the spy and a way to make stores over them.
type deltaEnv struct {
	srv     *dynamofake.Server
	spy     *spyTransport
	client  *dynamodb.Client
	elapsed time.Duration
	mu      sync.Mutex
}

func newDeltaEnv(t *testing.T) *deltaEnv {
	t.Helper()

	env := newBareEnv(t)
	env.srv.CreateTable(deltaTable, singleTable())

	return env
}

// newBareEnv is a fake with no table; the SDK makes one attempt for a call.
func newBareEnv(t *testing.T) *deltaEnv {
	t.Helper()

	srv := dynamofake.New(t)

	return newEnvOn(srv, srv.URL(), dynamofake.Transport(t))
}

// newBubbleEnv is a fake with the table of the tests and no listener: the SDK reaches it through the in-memory
// network, so the env runs inside a `testing/synctest` bubble, where a deadline is read from the clock of the bubble
// and not from the machine. Its stalled calls (see [dynamofake.Server.StallFrom]) hold the answer after its headers.
func newBubbleEnv() *deltaEnv {
	srv := dynamofake.NewHandler()
	network := memhttp.New()
	network.HandleStream(bubbleHost, srv)
	srv.CreateTable(deltaTable, singleTable())

	return newEnvOn(srv, "http://"+bubbleHost, network)
}

const bubbleHost = "dynamodb.test"

func newEnvOn(srv *dynamofake.Server, endpoint string, next http.RoundTripper) *deltaEnv {
	spy := &spyTransport{next: next}

	return &deltaEnv{
		srv: srv,
		spy: spy,
		client: dynamodb.New(dynamodb.Options{
			Region:       testRegion,
			BaseEndpoint: aws.String(endpoint),
			Credentials: credentials.NewStaticCredentialsProvider(
				testsecret.Decode("QUtJQVRFU1Q="),
				"secret",
				"",
			),
			HTTPClient:       &http.Client{Transport: spy},
			RetryMaxAttempts: 1,
		}),
	}
}

func singleTable() *dynamofake.Schema {
	return &dynamofake.Schema{
		HashKey: dynamokey.AttrPK, HashType: dynamofake.TypeS, RangeKey: dynamokey.AttrSK, RangeType: dynamofake.TypeS,
		Indexes: []dynamofake.Index{{
			Name: dynamokey.IndexChanged, HashKey: dynamokey.AttrPK, HashType: dynamofake.TypeS,
			RangeKey: dynamokey.AttrUpd, RangeType: dynamofake.TypeN, KeysOnly: true,
		}},
	}
}

// storeOn is a store whose sets read the elapsed time of the env and which does not wait between retries.
func (e *deltaEnv) storeOn(t *testing.T, opts ...dynamostore.Option) *dynamostore.Store {
	t.Helper()

	all := append([]dynamostore.Option{
		dynamostore.WithTiming(deltaset.Config{Elapsed: e.now}),
		dynamostore.WithBackoff(func(int) time.Duration { return 0 }),
	}, opts...)

	store, err := dynamostore.New(direct{client: e.client}, connName, nil, all...)
	require.NoError(t, err)

	return store
}

func (e *deltaEnv) now() time.Duration {
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.elapsed
}

func (e *deltaEnv) advance(d time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.elapsed += d
}

// flagItem is the JSON of an item of a flag: the definition is the map {"v": text}. An empty upd leaves the attribute
// out (the item is not in the index).
func flagItem(file, flag, text, upd string, rev int64) string {
	var parts []string

	parts = append(parts,
		fmt.Sprintf(`"pk":{"S":%q}`, "v1#"+file), fmt.Sprintf(`"sk":{"S":%q}`, "flag#"+flag),
		fmt.Sprintf(`"flag":{"S":%q}`, flag), fmt.Sprintf(`"def":{"M":{"v":{"S":%q}}}`, text))

	if upd != "" {
		parts = append(parts, fmt.Sprintf(`"upd":{"N":%q}`, upd), fmt.Sprintf(`"rev":{"N":"%d"}`, rev))
	}

	return "{" + strings.Join(parts, ",") + "}"
}

// tombItem is the JSON of a tombstone.
func tombItem(file, flag, upd string) string {
	return fmt.Sprintf(`{"pk":{"S":%q},"sk":{"S":%q},"flag":{"S":%q},"upd":{"N":%q},"del":{"BOOL":true}}`,
		"v1#"+file, "flag#"+flag, flag, upd)
}

func (e *deltaEnv) put(t *testing.T, item string) {
	t.Helper()
	require.NoError(t, e.srv.Put(deltaTable, item))
}

// decode reads the flag file of the tests: {"flag":{"v":"text"}}.
func decode(t *testing.T, body []byte) map[string]string {
	t.Helper()

	var parsed map[string]struct {
		V string `json:"v"`
	}

	require.NoError(t, json.Unmarshal(body, &parsed, jsonkit.Lenient()))

	out := make(map[string]string, len(parsed))
	for key, def := range parsed {
		out[key] = def.V
	}

	return out
}

// dynamofakeFailure is the answer of a service that fails: one call is refused with a server error.
func dynamofakeFailure() dynamofake.Failure {
	return dynamofake.Failure{Status: http.StatusInternalServerError, Code: codeInternal, Message: "x"}
}
