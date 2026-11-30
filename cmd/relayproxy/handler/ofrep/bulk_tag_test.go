package ofrep_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/ofrep"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/testdata/mock"
	"github.com/blackbirdworks/semaphore/ffcontext"
	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/protocol"
)

const (
	bulkArrayFlag    = "array-flag"
	bulkDisabledFlag = "disable-flag"
	bulkPath         = "/ofrep/v1/evaluate/flags"
	vipBody          = `{"context":{"targetingKey":"user-1","tier":"vip"}}`
	sizeBody         = `{"context":{"targetingKey":"user-1","n":1}}`
	streamURL        = "https://relay.example.com"
)

// probeSet is a flag set of the engine with the identity of the core: it counts the evaluations.
type probeSet struct {
	mock.Engine

	relay *relay
}

func (p *probeSet) EvaluationIdentity([]string) (service.EvaluationIdentity, bool) {
	return *p.relay.identity.Load(), !p.relay.cfg.notTaggable
}

func (p *probeSet) GetFlagStates(ctx context.Context, evalCtx ffcontext.Context, flags []string) flagstate.AllFlags {
	p.relay.evaluations.Add(1)

	return p.Engine.GetFlagStates(ctx, evalCtx, flags)
}

func (p *probeSet) AllFlagsState(ctx context.Context, evalCtx ffcontext.Context) flagstate.AllFlags {
	p.relay.evaluations.Add(1)

	return p.Engine.AllFlagsState(ctx, evalCtx)
}

// untaggedSet is a flag set of the engine that has no identity: it counts the evaluations.
type untaggedSet struct {
	mock.Engine

	relay *relay
}

func (p *untaggedSet) GetFlagStates(ctx context.Context, evalCtx ffcontext.Context, flags []string) flagstate.AllFlags {
	p.relay.evaluations.Add(1)

	return p.Engine.GetFlagStates(ctx, evalCtx, flags)
}

func (p *untaggedSet) AllFlagsState(ctx context.Context, evalCtx ffcontext.Context) flagstate.AllFlags {
	p.relay.evaluations.Add(1)

	return p.Engine.AllFlagsState(ctx, evalCtx)
}

// orderedProbeSet also evaluates in key order, as the core does.
type orderedProbeSet struct{ *probeSet }

func (p *orderedProbeSet) EachFlagState(
	ctx context.Context, evalCtx ffcontext.Context, flags []string, visit service.StateVisitor,
) {
	var states flagstate.AllFlags
	if len(flags) > 0 {
		states = p.GetFlagStates(ctx, evalCtx, flags)
	} else {
		states = p.AllFlagsState(ctx, evalCtx)
	}

	all := states.GetFlags()
	visit.Expect(len(all))

	keys := make([]string, 0, len(all))
	for key := range all {
		keys = append(keys, key)
	}

	slices.Sort(keys)

	for _, key := range keys {
		state := all[key]
		visit.Visit(key, &state)
	}
}

// relayConfig is the flag set and the controller of a relay of the tests.
type relayConfig struct {
	// memo is the size of the memo of the controller, the default one when it is zero, and none when it is negative.
	memo int
	// ordered is a flag set that evaluates in key order, as the core does.
	ordered bool
	// notTaggable is a flag set whose flags are not all pre-taggable.
	notTaggable bool
	// noIdentity is a flag set that has no identity.
	noIdentity bool
	// stream advertises the event stream in the answers.
	stream bool
	// legacyOnly drops the Semaphore metadata keys.
	legacyOnly bool
}

// relay is a controller on a flag set of the engine, kept across the requests: the controller has the memo.
type relay struct {
	identity    atomic.Pointer[service.EvaluationIdentity]
	evaluations *atomic.Int64
	ctrl        ofrep.EvaluateCtrl
	cfg         relayConfig
}

func baseIdentity() service.EvaluationIdentity {
	return service.EvaluationIdentity{Name: "tenant", State: "serving", Content: 7, Enrichment: 11, Flags: 9}
}

func newRelay(tb testing.TB, cfg relayConfig) *relay {
	tb.Helper()

	subject := &relay{cfg: cfg, evaluations: &atomic.Int64{}}
	identity := baseIdentity()
	subject.identity.Store(&identity)

	engineCfg := mock.FileConfig(configFlagsLocation)
	flagSets := mock.NewDefault(tb, &engineCfg).WithWrap(func(engine mock.Engine) service.FlagSet {
		tagged := &probeSet{Engine: engine, relay: subject}

		switch {
		case cfg.noIdentity:
			return &untaggedSet{Engine: engine, relay: subject}
		case cfg.ordered:
			return &orderedProbeSet{probeSet: tagged}
		default:
			return tagged
		}
	})

	opts := []ofrep.Option{ofrep.WithLegacyMetadataOnly(cfg.legacyOnly)}
	if cfg.memo != 0 {
		opts = append(opts, ofrep.WithBulkTagMemo(max(cfg.memo, 0)))
	}

	var stream ofrep.EventStream

	if cfg.stream {
		var err error

		stream, err = ofrep.NewEventStream(streamURL, 0)
		require.NoError(tb, err)
	}

	subject.ctrl = ofrep.NewOFREPEvaluate(flagSets, &metric.Metrics{}, stream, opts...)

	return subject
}

// request is one bulk request.
type request struct {
	// identity is the identity of the flag set for this request, the base one when nil.
	identity    *service.EvaluationIdentity
	body        string
	apiKey      string
	ifNoneMatch string
}

func baseRequest() request { return request{body: vipBody, apiKey: "key-1"} }

// with returns a copy of the request that the edits changed.
func (r request) with(edits ...func(*request)) request {
	for _, edit := range edits {
		edit(&r)
	}

	return r
}

func withBody(body string) func(*request) { return func(r *request) { r.body = body } }

func withAPIKey(key string) func(*request) { return func(r *request) { r.apiKey = key } }

func withMatch(tag string) func(*request) { return func(r *request) { r.ifNoneMatch = tag } }

func withIdentity(edit func(*service.EvaluationIdentity)) func(*request) {
	return func(r *request) {
		identity := baseIdentity()
		edit(&identity)
		r.identity = &identity
	}
}

// answer is what a request got back.
type answer struct {
	header http.Header
	body   string
	status int
}

// send sends the request through the route of the relay: the handler tags the body it sends.
func (subject *relay) send(tb testing.TB, req request) answer {
	tb.Helper()

	identity := baseIdentity()
	if req.identity != nil {
		identity = *req.identity
	}

	subject.identity.Store(&identity)

	httpReq := httptest.NewRequestWithContext(tb.Context(), http.MethodPost, bulkPath, strings.NewReader(req.body))
	httpReq.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	httpReq.Header.Set("X-Api-Key", req.apiKey)

	if req.ifNoneMatch != "" {
		httpReq.Header.Set("If-None-Match", req.ifNoneMatch)
	}

	var handlerErr error

	rec := httptest.NewRecorder()
	handlerErr = subject.ctrl.BulkEvaluate(rec, httpReq)

	require.NoError(tb, handlerErr)

	return answer{status: rec.Code, header: rec.Header(), body: rec.Body.String()}
}

// evaluationsOf is the number of evaluations that a request makes.
func (subject *relay) evaluationsOf(tb testing.TB, req request) (answer, int64) {
	tb.Helper()

	before := subject.evaluations.Load()
	got := subject.send(tb, req)

	return got, subject.evaluations.Load() - before
}

func strong(tag string) string { return tag }
func weak(tag string) string   { return "W/" + tag }
func star(string) string       { return "*" }
func other(string) string      { return `"another"` }
func inList(tag string) string { return `"another", ` + tag }

// A bulk request whose flags are all pre-taggable and that holds the tag of an answer that the controller sent is
// answered 304 with no flag evaluated, in every form of If-None-Match; any other request is evaluated, and answered as
// it always was. The tag is the one of the body, with or without the memo.
func TestEvaluateCtrl_BulkEvaluate(t *testing.T) {
	t.Parallel()

	const (
		ok          = http.StatusOK
		notModified = http.StatusNotModified
	)

	tests := []struct {
		form            func(string) string
		name            string
		cfg             relayConfig
		wantStatus      int
		wantEvaluations int64
	}{
		{name: "strong tag", form: strong, wantStatus: notModified},
		{name: "weak tag", form: weak, wantStatus: notModified},
		{name: "any tag", form: star, wantStatus: notModified},
		{name: "tag in a list", form: inList, wantStatus: notModified},
		{name: "another tag", form: other, wantStatus: ok, wantEvaluations: 1},
		{name: "no tag", wantStatus: ok, wantEvaluations: 1},
		{name: "ordered flag set", cfg: relayConfig{ordered: true}, form: strong, wantStatus: notModified},
		{name: "flag set that is not pre-taggable", cfg: relayConfig{notTaggable: true}, form: strong,
			wantStatus: notModified, wantEvaluations: 1},
		{name: "flag set without identity", cfg: relayConfig{noIdentity: true}, form: strong,
			wantStatus: notModified, wantEvaluations: 1},
		{name: "no memo", cfg: relayConfig{memo: -1}, form: strong, wantStatus: notModified, wantEvaluations: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			subject := newRelay(t, tt.cfg)

			first := subject.send(t, baseRequest())
			require.Equal(t, ok, first.status)
			require.NotEmpty(t, first.header.Get("ETag"))

			req := baseRequest()
			if tt.form != nil {
				req = req.with(withMatch(tt.form(first.header.Get("ETag"))))
			}

			got, evaluations := subject.evaluationsOf(t, req)
			assert.Equal(t, tt.wantStatus, got.status, "status")
			assert.Equal(t, tt.wantEvaluations, evaluations, "evaluations")

			if tt.wantStatus == notModified {
				assert.Empty(t, got.body, "no body")
				assert.Equal(t, first.header.Get("ETag"), got.header.Get("ETag"))
			} else {
				assert.Equal(t, first.body, got.body, "the same answer")
			}
		})
	}
}

// The tag of an answer is the one of its body (a length and a SHA-1), with the memo and without it, and the body
// is the same bytes.
func TestEvaluateCtrl_BulkEvaluate_SameAnswerWithoutTheMemo(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body string
	}{
		{name: "every flag", body: vipBody},
		{
			name: "a list",
			body: `{"context":{"targetingKey":"u","semaphore":{"flagList":["number-flag","array-flag"]}}}`,
		},
		{name: "no targeting key", body: `{"context":{"tier":"vip"}}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			withMemo := newRelay(t, relayConfig{}).send(t, baseRequest().with(withBody(tt.body)))
			without := newRelay(t, relayConfig{memo: -1}).send(t, baseRequest().with(withBody(tt.body)))

			assert.Equal(t, without.header.Get("ETag"), withMemo.header.Get("ETag"))
			assert.Equal(t, without.body, withMemo.body)
			assert.Regexp(t, `^"\d+-[0-9a-f]{40}"$`, withMemo.header.Get("ETag"), "the tag of the body")
		})
	}
}

// The memo is keyed by everything that decides the body: a request that differs from the answered one in any one input
// is evaluated, and one that differs in nothing the evaluation tells apart (the order of the keys of an object, 1 and
// 1.0) is not.
func TestEvaluateCtrl_BulkEvaluate_Key(t *testing.T) {
	t.Parallel()

	const list = `{"context":{"targetingKey":"u","semaphore":{"flagList":%s}}}`

	listOf := func(keys string) string { return strings.Replace(list, "%s", keys, 1) }

	tests := []struct {
		// answered is the request that the memo has the tag of; asked is sent with that tag.
		answered request
		asked    request
		name     string
		cfg      relayConfig
		wantHit  bool
	}{
		{name: "same request", answered: baseRequest(), asked: baseRequest(), wantHit: true},
		{name: "order of the keys",
			answered: baseRequest().with(withBody(`{"context":{"a":1,"b":"x","targetingKey":"u"}}`)),
			asked:    baseRequest().with(withBody(`{"context":{"targetingKey":"u","b":"x","a":1}}`)), wantHit: true},
		{name: "order of the keys of a nested object",
			answered: baseRequest().with(withBody(`{"context":{"o":{"a":1,"b":[{"c":1,"d":2}]}}}`)),
			asked:    baseRequest().with(withBody(`{"context":{"o":{"b":[{"d":2,"c":1}],"a":1}}}`)), wantHit: true},
		{name: "number written as a float", answered: baseRequest().with(withBody(sizeBody)),
			asked: baseRequest().with(withBody(`{"context":{"targetingKey":"user-1","n":1.0}}`)), wantHit: true},
		{name: "number written with an exponent", answered: baseRequest().with(withBody(sizeBody)),
			asked: baseRequest().with(withBody(`{"context":{"targetingKey":"user-1","n":1e0}}`)), wantHit: true},
		{
			name:     "white space",
			answered: baseRequest(),
			asked:    baseRequest().with(withBody("{ \"context\" : {\"targetingKey\":\"user-1\",\n\"tier\": \"vip\"} }")),
			wantHit:  true,
		},
		{
			name:     "API key without an event stream",
			answered: baseRequest(),
			asked:    baseRequest().with(withAPIKey("key-2")),
			wantHit:  true,
		},
		{name: "API key with the same event stream key", cfg: relayConfig{stream: true}, answered: baseRequest(),
			asked: baseRequest(), wantHit: true},

		{name: "context value", answered: baseRequest(),
			asked: baseRequest().with(withBody(`{"context":{"targetingKey":"user-1","tier":"gold"}}`))},
		{name: "targeting key", answered: baseRequest(),
			asked: baseRequest().with(withBody(`{"context":{"targetingKey":"user-2","tier":"vip"}}`))},
		{name: "extra attribute", answered: baseRequest(),
			asked: baseRequest().with(withBody(`{"context":{"targetingKey":"user-1","tier":"vip","x":1}}`))},
		{name: "renamed attribute", answered: baseRequest(),
			asked: baseRequest().with(withBody(`{"context":{"targetingKey":"user-1","level":"vip"}}`))},
		{name: "values swapped between keys", answered: baseRequest().with(withBody(`{"context":{"a":"x","b":"y"}}`)),
			asked: baseRequest().with(withBody(`{"context":{"a":"y","b":"x"}}`))},
		{name: "number", answered: baseRequest().with(withBody(sizeBody)),
			asked: baseRequest().with(withBody(`{"context":{"targetingKey":"user-1","n":2}}`))},
		{name: "fraction", answered: baseRequest().with(withBody(sizeBody)),
			asked: baseRequest().with(withBody(`{"context":{"targetingKey":"user-1","n":1.5}}`))},
		{name: "number as a string", answered: baseRequest().with(withBody(sizeBody)),
			asked: baseRequest().with(withBody(`{"context":{"targetingKey":"user-1","n":"1"}}`))},
		{name: "number as a boolean", answered: baseRequest().with(withBody(sizeBody)),
			asked: baseRequest().with(withBody(`{"context":{"targetingKey":"user-1","n":true}}`))},
		{name: "number as null", answered: baseRequest().with(withBody(sizeBody)),
			asked: baseRequest().with(withBody(`{"context":{"targetingKey":"user-1","n":null}}`))},
		{name: "number as a list", answered: baseRequest().with(withBody(sizeBody)),
			asked: baseRequest().with(withBody(`{"context":{"targetingKey":"user-1","n":[1]}}`))},
		{name: "number as an object", answered: baseRequest().with(withBody(sizeBody)),
			asked: baseRequest().with(withBody(`{"context":{"targetingKey":"user-1","n":{"n":1}}}`))},
		{name: "false and null", answered: baseRequest().with(withBody(`{"context":{"b":false}}`)),
			asked: baseRequest().with(withBody(`{"context":{"b":null}}`))},
		{name: "order of a list", answered: baseRequest().with(withBody(`{"context":{"l":[1,2]}}`)),
			asked: baseRequest().with(withBody(`{"context":{"l":[2,1]}}`))},
		{name: "nested value", answered: baseRequest().with(withBody(`{"context":{"o":{"a":{"b":1}}}}`)),
			asked: baseRequest().with(withBody(`{"context":{"o":{"a":{"b":2}}}}`))},
		{
			name:     "string split between two values",
			answered: baseRequest().with(withBody(`{"context":{"l":["ab","c"]}}`)),
			asked:    baseRequest().with(withBody(`{"context":{"l":["a","bc"]}}`)),
		},
		{name: "long string", answered: baseRequest().with(withBody(`{"context":{"s":"0123456789abcdef0123"}}`)),
			asked: baseRequest().with(withBody(`{"context":{"s":"0123456789abcdef0124"}}`))},
		{name: "flag list against none", answered: baseRequest().with(withBody(listOf(`["a"]`))),
			asked: baseRequest().with(withBody(`{"context":{"targetingKey":"u"}}`))},
		{name: "flag list other flag", answered: baseRequest().with(withBody(listOf(`["a"]`))),
			asked: baseRequest().with(withBody(listOf(`["b"]`)))},
		{name: "flag list one more flag", answered: baseRequest().with(withBody(listOf(`["a"]`))),
			asked: baseRequest().with(withBody(listOf(`["a","b"]`)))},
		{name: "flag list of the legacy key", answered: baseRequest().with(withBody(listOf(`["a"]`))),
			asked: baseRequest().with(withBody(`{"context":{"targetingKey":"u","gofeatureflag":{"flagList":["a"]}}}`))},

		{name: "flag set name", answered: baseRequest(),
			asked: baseRequest().with(withIdentity(func(i *service.EvaluationIdentity) { i.Name = "other" }))},
		{name: "flag set state", answered: baseRequest(),
			asked: baseRequest().with(withIdentity(func(i *service.EvaluationIdentity) { i.State = "pending" }))},
		{name: "flag set content", answered: baseRequest(),
			asked: baseRequest().with(withIdentity(func(i *service.EvaluationIdentity) { i.Content++ }))},
		{name: "flag set enrichment", answered: baseRequest(),
			asked: baseRequest().with(withIdentity(func(i *service.EvaluationIdentity) { i.Enrichment++ }))},
		{name: "flag set size", answered: baseRequest(),
			asked: baseRequest().with(withIdentity(func(i *service.EvaluationIdentity) { i.Flags++ }))},
		{
			name:     "name and state are two strings",
			answered: baseRequest().with(withIdentity(func(i *service.EvaluationIdentity) { i.Name, i.State = "ab", "c" })),
			asked:    baseRequest().with(withIdentity(func(i *service.EvaluationIdentity) { i.Name, i.State = "a", "bc" })),
		},

		{name: "API key with an event stream", cfg: relayConfig{stream: true}, answered: baseRequest(),
			asked: baseRequest().with(withAPIKey("key-2"))},
		{name: "no API key with an event stream", cfg: relayConfig{stream: true}, answered: baseRequest(),
			asked: baseRequest().with(withAPIKey(""))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			subject := newRelay(t, tt.cfg)

			issued := subject.send(t, tt.answered)
			require.Equal(t, http.StatusOK, issued.status)

			got, evaluations := subject.evaluationsOf(t, tt.asked.with(withMatch(issued.header.Get("ETag"))))

			if tt.wantHit {
				assert.Equal(t, http.StatusNotModified, got.status)
				assert.Zero(t, evaluations, "no flag is evaluated")
			} else {
				assert.Equal(t, int64(1), evaluations, "the request is evaluated")
			}
		})
	}
}

// A request that carries the tag of an answer of the API key of the stream URL is evaluated when its key is another:
// the answer has the URL of the key of the request.
func TestEvaluateCtrl_BulkEvaluate_APIKeyOfTheStream(t *testing.T) {
	t.Parallel()

	subject := newRelay(t, relayConfig{stream: true})

	issued := subject.send(t, baseRequest())
	require.Contains(t, issued.body, "apiKey=key-1")

	got, evaluations := subject.evaluationsOf(
		t,
		baseRequest().with(withAPIKey("key-2"), withMatch(issued.header.Get("ETag"))),
	)
	assert.Equal(t, http.StatusOK, got.status)
	assert.Equal(t, int64(1), evaluations)
	assert.Contains(t, got.body, "apiKey=key-2")
	assert.NotContains(t, got.body, "key-1")
}

// The memo keeps a fixed number of answers: the oldest goes, and its request is evaluated again; the others are still
// answered from the memo.
func TestEvaluateCtrl_BulkEvaluate_MemoSize(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 8192, ofrep.DefaultBulkTagMemo, "the size that the documentation names")

	subject := newRelay(t, relayConfig{memo: 2})
	users := []string{"u1", "u2", "u3"}
	tags := make([]string, 0, len(users))

	for _, user := range users {
		got := subject.send(t, baseRequest().with(withBody(`{"context":{"targetingKey":"`+user+`"}}`)))
		require.Equal(t, http.StatusOK, got.status)

		tags = append(tags, got.header.Get("ETag"))
	}

	tests := []struct {
		name            string
		user            int
		wantEvaluations int64
	}{
		{name: "oldest", user: 0, wantEvaluations: 1},
		{name: "newest", user: 2},
	}

	for _, tt := range tests {
		req := baseRequest().with(
			withBody(`{"context":{"targetingKey":"`+users[tt.user]+`"}}`), withMatch(tags[tt.user]),
		)

		got, evaluations := subject.evaluationsOf(t, req)
		assert.Equal(t, http.StatusNotModified, got.status, tt.name)
		assert.Equal(t, tt.wantEvaluations, evaluations, tt.name)
	}
}

// Concurrent requests that hold the tag are all answered 304 with no evaluation, and concurrent first requests are all
// answered in full.
func TestEvaluateCtrl_BulkEvaluate_Concurrent(t *testing.T) {
	t.Parallel()

	const workers = 8

	subject := newRelay(t, relayConfig{memo: 4})
	issued := subject.send(t, baseRequest())

	statuses := make([]int, workers)
	bodies := make([]string, workers)

	var wg sync.WaitGroup

	for i := range workers {
		wg.Go(func() {
			// a new user for the first half: every one is a miss that fills the small memo
			req := baseRequest().with(withMatch(issued.header.Get("ETag")))
			if i%2 == 0 {
				req = baseRequest().with(withBody(`{"context":{"targetingKey":"w` + string(rune('a'+i)) + `"}}`))
			}

			got := subject.send(t, req)
			statuses[i], bodies[i] = got.status, got.body
		})
	}

	wg.Wait()

	for i := range workers {
		if i%2 == 0 {
			assert.Equal(t, http.StatusOK, statuses[i], i)
			assert.NotEmpty(t, bodies[i], i)
		} else {
			assert.Equal(t, http.StatusNotModified, statuses[i], i)
			assert.Empty(t, bodies[i], i)
		}
	}
}

// The entries of a bulk answer are in ascending key order, each flag once, whether the flag set evaluates in order or
// not, and the two answers are the same bytes.
func TestEvaluateCtrl_BulkEvaluate_Order(t *testing.T) {
	t.Parallel()

	listBody := func(keys string) string {
		return `{"context":{"targetingKey":"u","semaphore":{"flagList":` + keys + `}}}`
	}

	tests := []struct {
		name     string
		body     string
		wantKeys []string
	}{
		{name: "every flag", body: vipBody, wantKeys: []string{
			bulkArrayFlag,
			bulkDisabledFlag,
			"flag-only-for-admin",
			"new-admin-access",
			numberFlag,
			"targeting-key-rule",
			"test-flag-rule-apply",
			"test-flag-rule-apply-false",
			"test-flag-rule-not-apply",
		}},
		{name: "list out of order", body: listBody(`["number-flag","array-flag","disable-flag"]`),
			wantKeys: []string{bulkArrayFlag, bulkDisabledFlag, numberFlag}},
		{
			name:     "list with a duplicate and an unknown flag",
			body:     listBody(`["number-flag","no-such","array-flag","number-flag"]`),
			wantKeys: []string{bulkArrayFlag, numberFlag},
		},
		{name: "list in order", body: listBody(`["array-flag","number-flag"]`),
			wantKeys: []string{bulkArrayFlag, numberFlag}},
		{name: "list of unknown flags", body: listBody(`["no-such"]`), wantKeys: []string{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := baseRequest().with(withBody(tt.body))
			fromOrdered := newRelay(t, relayConfig{ordered: true}).send(t, req)
			fromMap := newRelay(t, relayConfig{noIdentity: true}).send(t, req)

			assert.Equal(t, fromMap.body, fromOrdered.body, "the same bytes")
			assert.Equal(t, fromMap.header.Get("ETag"), fromOrdered.header.Get("ETag"), "the same tag")
			assert.Equal(t, tt.wantKeys, keysOfBulkBody(t, fromOrdered.body))
		})
	}
}

// keysOfBulkBody is the keys of the entries of a bulk answer, in order.
func keysOfBulkBody(tb testing.TB, body string) []string {
	tb.Helper()

	var decoded struct {
		Flags []struct {
			Key string `json:"key"`
		} `json:"flags"`
	}

	require.NoError(tb, json.Unmarshal([]byte(body), &decoded))

	keys := make([]string, 0, len(decoded.Flags))
	for _, flag := range decoded.Flags {
		keys = append(keys, flag.Key)
	}

	return keys
}

// Capabilities states what the engine has, and the identity of the probe.
func (s *probeSet) Capabilities() service.FlagSetCapabilities {
	engine := s.Engine.Capabilities()
	engine.Tagger = s

	return engine
}

// Capabilities states what the engine has, and no identity.
func (s *untaggedSet) Capabilities() service.FlagSetCapabilities { return s.Engine.Capabilities() }

// Capabilities states what the probe has, and the evaluation in key order.
func (s *orderedProbeSet) Capabilities() service.FlagSetCapabilities {
	caps := s.probeSet.Capabilities()
	caps.Ordered = s

	return caps
}
