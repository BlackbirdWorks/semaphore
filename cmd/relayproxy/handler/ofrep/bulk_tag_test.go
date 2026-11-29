package ofrep_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api/middleware"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/ofrep"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/testdata/mock"
	"github.com/blackbirdworks/semaphore/ffcontext"
	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/stringsx"
)

const (
	preTagPrefix = `"pt1-`
	bulkPath     = "/ofrep/v1/evaluate/flags"
	vipBody      = `{"context":{"targetingKey":"user-1","tier":"vip"}}`
)

// probeSet is a flag set of the engine with the tag of the core: it counts the evaluations, and it says what its tag is
// made of.
type probeSet struct {
	mock.Engine
	evaluations *atomic.Int64
	identity    service.EvaluationIdentity
	taggable    bool
}

func (p probeSet) EvaluationIdentity([]string) (service.EvaluationIdentity, bool) {
	return p.identity, p.taggable
}

func (p probeSet) GetFlagStates(ctx context.Context, evalCtx ffcontext.Context, flags []string) flagstate.AllFlags {
	p.evaluations.Add(1)

	return p.Engine.GetFlagStates(ctx, evalCtx, flags)
}

func (p probeSet) AllFlagsState(ctx context.Context, evalCtx ffcontext.Context) flagstate.AllFlags {
	p.evaluations.Add(1)

	return p.Engine.AllFlagsState(ctx, evalCtx)
}

// untaggedSet is a flag set of the engine that has no tag: it counts the evaluations.
type untaggedSet struct {
	mock.Engine
	evaluations *atomic.Int64
}

func (p untaggedSet) GetFlagStates(ctx context.Context, evalCtx ffcontext.Context, flags []string) flagstate.AllFlags {
	p.evaluations.Add(1)

	return p.Engine.GetFlagStates(ctx, evalCtx, flags)
}

func (p untaggedSet) AllFlagsState(ctx context.Context, evalCtx ffcontext.Context) flagstate.AllFlags {
	p.evaluations.Add(1)

	return p.Engine.AllFlagsState(ctx, evalCtx)
}

// orderedProbeSet also evaluates in key order, as the core does.
type orderedProbeSet struct{ probeSet }

func (p orderedProbeSet) EachFlagState(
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
		visit.Visit(key, all[key])
	}
}

// probeResolver serves the probe set to every key.
type probeResolver struct {
	*mock.FlagSets
	set service.FlagSet
}

func (r probeResolver) FlagSet(string) (service.FlagSet, error) { return r.set, nil }

// probe is one bulk request, and the flag set and the relay it is sent to.
type probe struct {
	eventStream  ofrep.EventStream
	identity     service.EvaluationIdentity
	body         string
	apiKey       string
	kind         string
	ifNoneMatch  string
	legacyOnly   bool
	notTaggable  bool
	noTagSupport bool
}

// the kinds of flag set of a probe.
const (
	kindTagged  = ""
	kindOrdered = "ordered"
)

func baseProbe() probe {
	return probe{
		body: vipBody, apiKey: "key-1",
		identity: service.EvaluationIdentity{
			Name: "tenant", State: "serving", Content: 7, Enrichment: 11, Flags: 9,
		},
	}
}

// answer is what a probe got back.
type answer struct {
	header      http.Header
	body        string
	status      int
	evaluations int64
}

func (p probe) send(tb testing.TB) answer {
	tb.Helper()

	cfg := mock.FileConfig(configFlagsLocation)
	flagSets := mock.NewDefault(tb, &cfg)
	counter := &atomic.Int64{}

	var set service.FlagSet = probeSet{
		Engine: mock.Engine{GoFeatureFlag: flagSets.Client(stringsx.DefaultFlagSetName)}, evaluations: counter, identity: p.identity,
		taggable: !p.notTaggable,
	}

	switch {
	case p.kind == kindOrdered:
		set = orderedProbeSet{probeSet: set.(probeSet)}
	case p.noTagSupport:
		set = untaggedSet{Engine: mock.Engine{GoFeatureFlag: flagSets.Client(stringsx.DefaultFlagSetName)}, evaluations: counter}
	}

	ctrl := ofrep.NewOFREPEvaluate(probeResolver{FlagSets: flagSets, set: set}, &metric.Metrics{}, p.eventStream,
		ofrep.WithLegacyMetadataOnly(p.legacyOnly))

	req := httptest.NewRequestWithContext(tb.Context(), http.MethodPost, bulkPath, strings.NewReader(p.body))
	req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	req.Header.Set("X-API-Key", p.apiKey)

	if p.ifNoneMatch != "" {
		req.Header.Set("If-None-Match", p.ifNoneMatch)
	}

	// the route of the relay has the ETag middleware in front of the handler
	rec := httptest.NewRecorder()
	middleware.ETag()(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.NoError(tb, ctrl.BulkEvaluate(w, r))
	})).ServeHTTP(rec, req)

	return answer{status: rec.Code, header: rec.Header(), body: rec.Body.String(), evaluations: counter.Load()}
}

func withStream(p probe, baseURL string, delay int) probe {
	stream, err := ofrep.NewEventStream(baseURL, delay)
	if err != nil {
		panic(err)
	}

	p.eventStream = stream

	return p
}

func strong(tag string) string { return tag }
func weak(tag string) string   { return "W/" + tag }
func star(string) string       { return "*" }
func other(string) string      { return `"another"` }
func inList(tag string) string { return `"another", ` + tag }

func notTaggable(p probe) probe  { p.notTaggable = true; return p }
func noTagSupport(p probe) probe { p.noTagSupport = true; return p }
func ordered(p probe) probe      { p.kind = kindOrdered; return p }

// A bulk request whose flags are all taggable before evaluation is tagged with a hash of what the answer is made from:
// the request that carries the tag is answered 304 without a flag being evaluated, in the strong and the weak form of
// the tag, and a request that is not taggable keeps the tag of its body and its evaluation. A tag of one scheme never
// matches the other.
func TestEvaluateCtrl_BulkEvaluate(t *testing.T) {
	t.Parallel()

	const (
		ok          = http.StatusOK
		notModified = http.StatusNotModified
	)

	tests := []struct {
		// issuer is the request whose tag is sent, nil for the tag of the first answer of the row itself.
		issuer *probe
		// form turns the tag into the If-None-Match header, nil for no revalidation.
		form           func(string) string
		name           string
		probe          probe
		wantStatus     int
		wantEvaluation int64
		wantPreTag     bool
	}{
		{name: "taggable flag set", probe: baseProbe(), wantPreTag: true, wantStatus: ok, wantEvaluation: 1},
		{name: "taggable ordered flag set", probe: ordered(baseProbe()), wantPreTag: true, wantStatus: ok,
			wantEvaluation: 1},
		{name: "not taggable flag set", probe: notTaggable(baseProbe()), wantStatus: ok, wantEvaluation: 1},
		{name: "flag set that does not tag", probe: noTagSupport(baseProbe()), wantStatus: ok, wantEvaluation: 1},
		{name: "revalidation of a taggable flag set", probe: baseProbe(), form: strong, wantPreTag: true,
			wantStatus: notModified},
		{name: "weak revalidation of a taggable flag set", probe: baseProbe(), form: weak, wantPreTag: true,
			wantStatus: notModified},
		{name: "revalidation of a taggable ordered flag set", probe: ordered(baseProbe()), form: strong,
			wantPreTag: true, wantStatus: notModified},
		{name: "revalidation of a not taggable flag set", probe: notTaggable(baseProbe()), form: strong,
			wantStatus: notModified, wantEvaluation: 1},
		{name: "revalidation of a flag set that does not tag", probe: noTagSupport(baseProbe()), form: strong,
			wantStatus: notModified, wantEvaluation: 1},
		{name: "pre-evaluation tag sent to a not taggable flag set", probe: notTaggable(baseProbe()), form: strong,
			issuer: ptr(baseProbe()), wantStatus: ok, wantEvaluation: 1},
		{name: "tag of the body sent to a taggable flag set", probe: baseProbe(), form: strong,
			issuer: ptr(notTaggable(baseProbe())), wantPreTag: true, wantStatus: ok, wantEvaluation: 1},
		{name: "any tag", probe: baseProbe(), form: star, wantPreTag: true, wantStatus: notModified},
		{name: "other tag", probe: baseProbe(), form: other, wantPreTag: true, wantStatus: ok, wantEvaluation: 1},
		{name: "list of tags", probe: baseProbe(), form: inList, wantPreTag: true, wantStatus: notModified},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			first := tt.probe.send(t)
			require.Equal(t, http.StatusOK, first.status)
			require.NotEmpty(t, first.header.Get("ETag"))
			assert.Equal(t, tt.wantPreTag, strings.HasPrefix(first.header.Get("ETag"), preTagPrefix), "the kind of tag")

			got := first

			if tt.form != nil {
				issued := first
				if tt.issuer != nil {
					issued = tt.issuer.send(t)
				}

				second := tt.probe
				second.ifNoneMatch = tt.form(issued.header.Get("ETag"))
				got = second.send(t)
			}

			assert.Equal(t, tt.wantStatus, got.status, "status")
			assert.Equal(t, tt.wantEvaluation, got.evaluations, "evaluations")

			if tt.wantStatus == notModified {
				assert.Empty(t, got.body, "no body")
				assert.NotEmpty(t, got.header.Get("ETag"))
			}
		})
	}
}

func ptr[T any](v T) *T { return &v }

func withBody(p probe, body string) probe { p.body = body; return p }

func withAPIKey(p probe, key string) probe { p.apiKey = key; return p }

func withIdentity(p probe, edit func(*service.EvaluationIdentity)) probe {
	edit(&p.identity)

	return p
}

func withLegacyOnly(p probe) probe { p.legacyOnly = true; return p }

const sizeBody = `{"context":{"targetingKey":"user-1","n":1}}`

// The tag is a hash of everything that reaches the body: two requests that differ in any one input never share a tag,
// and the inputs that the evaluation does not tell apart (the order of the keys of an object, 1 and 1.0) do.
func TestEvaluateCtrl_BulkEvaluate_Tag(t *testing.T) {
	t.Parallel()

	const (
		list      = `{"context":{"targetingKey":"u","semaphore":{"flagList":%s}}}`
		streamURL = "https://relay.example.com"
	)

	listOf := func(keys string) string { return strings.Replace(list, "%s", keys, 1) }

	tests := []struct {
		name string
		// ref is the request that the row is compared with.
		ref      probe
		probe    probe
		wantSame bool
	}{
		{name: "same request", ref: baseProbe(), probe: baseProbe(), wantSame: true},
		{name: "order of the keys", ref: withBody(baseProbe(), `{"context":{"a":1,"b":"x","targetingKey":"u"}}`),
			probe: withBody(baseProbe(), `{"context":{"targetingKey":"u","b":"x","a":1}}`), wantSame: true},
		{name: "order of the keys of a nested object",
			ref:   withBody(baseProbe(), `{"context":{"o":{"a":1,"b":[{"c":1,"d":2}]}}}`),
			probe: withBody(baseProbe(), `{"context":{"o":{"b":[{"d":2,"c":1}],"a":1}}}`), wantSame: true},
		{name: "number written as a float", ref: withBody(baseProbe(), sizeBody),
			probe: withBody(baseProbe(), `{"context":{"targetingKey":"user-1","n":1.0}}`), wantSame: true},
		{name: "number written with an exponent", ref: withBody(baseProbe(), sizeBody),
			probe: withBody(baseProbe(), `{"context":{"targetingKey":"user-1","n":1e0}}`), wantSame: true},
		{name: "white space", ref: baseProbe(),
			probe: withBody(baseProbe(), "{ \"context\" : {\"targetingKey\":\"user-1\",\n\"tier\": \"vip\"} }"), wantSame: true},
		{name: "API key without an event stream", ref: baseProbe(), probe: withAPIKey(baseProbe(), "key-2"),
			wantSame: true},

		{name: "context value", ref: baseProbe(),
			probe: withBody(baseProbe(), `{"context":{"targetingKey":"user-1","tier":"gold"}}`)},
		{name: "targeting key", ref: baseProbe(),
			probe: withBody(baseProbe(), `{"context":{"targetingKey":"user-2","tier":"vip"}}`)},
		{name: "extra attribute", ref: baseProbe(),
			probe: withBody(baseProbe(), `{"context":{"targetingKey":"user-1","tier":"vip","x":1}}`)},
		{name: "renamed attribute", ref: baseProbe(),
			probe: withBody(baseProbe(), `{"context":{"targetingKey":"user-1","level":"vip"}}`)},
		{name: "values swapped between keys", ref: withBody(baseProbe(), `{"context":{"a":"x","b":"y"}}`),
			probe: withBody(baseProbe(), `{"context":{"a":"y","b":"x"}}`)},
		{name: "number", ref: withBody(baseProbe(), sizeBody),
			probe: withBody(baseProbe(), `{"context":{"targetingKey":"user-1","n":2}}`)},
		{name: "fraction", ref: withBody(baseProbe(), sizeBody),
			probe: withBody(baseProbe(), `{"context":{"targetingKey":"user-1","n":1.5}}`)},
		{name: "number as a string", ref: withBody(baseProbe(), sizeBody),
			probe: withBody(baseProbe(), `{"context":{"targetingKey":"user-1","n":"1"}}`)},
		{name: "number as a boolean", ref: withBody(baseProbe(), sizeBody),
			probe: withBody(baseProbe(), `{"context":{"targetingKey":"user-1","n":true}}`)},
		{name: "number as null", ref: withBody(baseProbe(), sizeBody),
			probe: withBody(baseProbe(), `{"context":{"targetingKey":"user-1","n":null}}`)},
		{name: "number as a list", ref: withBody(baseProbe(), sizeBody),
			probe: withBody(baseProbe(), `{"context":{"targetingKey":"user-1","n":[1]}}`)},
		{name: "number as an object", ref: withBody(baseProbe(), sizeBody),
			probe: withBody(baseProbe(), `{"context":{"targetingKey":"user-1","n":{"n":1}}}`)},
		{name: "false and null", ref: withBody(baseProbe(), `{"context":{"b":false}}`),
			probe: withBody(baseProbe(), `{"context":{"b":null}}`)},
		{name: "order of a list", ref: withBody(baseProbe(), `{"context":{"l":[1,2]}}`),
			probe: withBody(baseProbe(), `{"context":{"l":[2,1]}}`)},
		{name: "nested value", ref: withBody(baseProbe(), `{"context":{"o":{"a":{"b":1}}}}`),
			probe: withBody(baseProbe(), `{"context":{"o":{"a":{"b":2}}}}`)},
		{name: "string split between two values", ref: withBody(baseProbe(), `{"context":{"l":["ab","c"]}}`),
			probe: withBody(baseProbe(), `{"context":{"l":["a","bc"]}}`)},
		{name: "long string", ref: withBody(baseProbe(), `{"context":{"s":"0123456789abcdef0123"}}`),
			probe: withBody(baseProbe(), `{"context":{"s":"0123456789abcdef0124"}}`)},
		{name: "flag list against none", ref: withBody(baseProbe(), listOf(`["a"]`)),
			probe: withBody(baseProbe(), `{"context":{"targetingKey":"u"}}`)},
		{name: "flag list other flag", ref: withBody(baseProbe(), listOf(`["a"]`)),
			probe: withBody(baseProbe(), listOf(`["b"]`))},
		{name: "flag list one more flag", ref: withBody(baseProbe(), listOf(`["a"]`)),
			probe: withBody(baseProbe(), listOf(`["a","b"]`))},
		{name: "flag list of the legacy key", ref: withBody(baseProbe(), listOf(`["a"]`)),
			probe: withBody(baseProbe(), `{"context":{"targetingKey":"u","gofeatureflag":{"flagList":["a"]}}}`)},

		{name: "flag set name", ref: baseProbe(),
			probe: withIdentity(baseProbe(), func(i *service.EvaluationIdentity) { i.Name = "other" })},
		{name: "flag set state", ref: baseProbe(),
			probe: withIdentity(baseProbe(), func(i *service.EvaluationIdentity) { i.State = "pending" })},
		{name: "flag set content", ref: baseProbe(),
			probe: withIdentity(baseProbe(), func(i *service.EvaluationIdentity) { i.Content++ })},
		{name: "flag set enrichment", ref: baseProbe(),
			probe: withIdentity(baseProbe(), func(i *service.EvaluationIdentity) { i.Enrichment++ })},
		{name: "flag set size", ref: baseProbe(),
			probe: withIdentity(baseProbe(), func(i *service.EvaluationIdentity) { i.Flags++ })},
		{name: "name and state are two strings", ref: withIdentity(baseProbe(), func(i *service.EvaluationIdentity) {
			i.Name, i.State = "ab", "c"
		}), probe: withIdentity(baseProbe(), func(i *service.EvaluationIdentity) { i.Name, i.State = "a", "bc" })},

		{name: "legacy metadata only", ref: baseProbe(), probe: withLegacyOnly(baseProbe())},
		{name: "event stream advertised", ref: baseProbe(), probe: withStream(baseProbe(), streamURL, 0)},
		{name: "event stream URL", ref: withStream(baseProbe(), streamURL, 0),
			probe: withStream(baseProbe(), "https://relay.example.org", 0)},
		{name: "event stream delay", ref: withStream(baseProbe(), streamURL, 0),
			probe: withStream(baseProbe(), streamURL, 30)},
		{name: "API key with an event stream", ref: withStream(baseProbe(), streamURL, 0),
			probe: withAPIKey(withStream(baseProbe(), streamURL, 0), "key-2")},
		{name: "no API key with an event stream", ref: withStream(baseProbe(), streamURL, 0),
			probe: withAPIKey(withStream(baseProbe(), streamURL, 0), "")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			want := tt.ref.send(t).header.Get("ETag")
			got := tt.probe.send(t).header.Get("ETag")

			require.True(t, strings.HasPrefix(want, preTagPrefix), "the reference has a pre-evaluation tag: %s", want)
			require.True(t, strings.HasPrefix(got, preTagPrefix), "the request has a pre-evaluation tag: %s", got)

			if tt.wantSame {
				assert.Equal(t, want, got)
			} else {
				assert.NotEqual(t, want, got)
			}

			if tt.probe.apiKey != "" {
				assert.NotContains(t, got, tt.probe.apiKey, "the tag does not give the API key back")
			}
		})
	}
}

// A tag is never accepted by a request of another API key when the answer carries the key (the event stream URL): the
// request is evaluated and answered in full.
func TestEvaluateCtrl_BulkEvaluate_TagOfAnotherKey(t *testing.T) {
	t.Parallel()

	const streamURL = "https://relay.example.com"

	tests := []struct {
		name       string
		probe      probe
		wantStatus int
	}{
		{name: "event stream", probe: withStream(baseProbe(), streamURL, 0), wantStatus: http.StatusOK},
		{name: "no event stream", probe: baseProbe(), wantStatus: http.StatusNotModified},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			issued := withAPIKey(tt.probe, "key-1").send(t)

			other := withAPIKey(tt.probe, "key-2")
			other.ifNoneMatch = issued.header.Get("ETag")
			got := other.send(t)

			assert.Equal(t, tt.wantStatus, got.status)

			if tt.wantStatus == http.StatusOK {
				assert.Contains(t, got.body, "apiKey=key-2", "the URL of the stream has the key of the request")
				assert.NotContains(t, got.body, "key-1")
			}
		})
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
			"array-flag", "disable-flag", "flag-only-for-admin", "new-admin-access", "number-flag", "targeting-key-rule",
			"test-flag-rule-apply", "test-flag-rule-apply-false", "test-flag-rule-not-apply",
		}},
		{name: "list out of order", body: listBody(`["number-flag","array-flag","disable-flag"]`),
			wantKeys: []string{"array-flag", "disable-flag", "number-flag"}},
		{name: "list with a duplicate and an unknown flag", body: listBody(`["number-flag","no-such","array-flag","number-flag"]`),
			wantKeys: []string{"array-flag", "number-flag"}},
		{name: "list in order", body: listBody(`["array-flag","number-flag"]`),
			wantKeys: []string{"array-flag", "number-flag"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fromOrdered := ordered(withBody(baseProbe(), tt.body)).send(t)
			fromMap := withBody(baseProbe(), tt.body).send(t)

			assert.Equal(t, fromMap.body, fromOrdered.body, "the same bytes")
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
