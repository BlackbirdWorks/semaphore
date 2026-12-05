package corehttp_test

import (
	"crypto/sha256"
	"encoding/hex"
	jsonv2 "encoding/json/v2"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

const (
	parityContexts = 150
	// parityPerContext is how many flags each context is asked for one by one, on OFREP and on the legacy route.
	parityPerContext = 6
	paritySegments   = "paritypeople"
	parityFlagsObj   = "parity-flags"
)

// parityFlagsYAML is a flag for every way that the evaluation context is read: the queries of the engine on every
// type, JSONLogic, the segments, the bucketing key, and the dated strategies.
const parityFlagsYAML = `
q-tier:
  trackEvents: true
  variations: {on: true, off: false}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: on}
  defaultRule: {name: default, variation: off}
  metadata: {team: core}
q-num:
  variations: {hit: hit, miss: miss, other: other}
  targeting:
    - {name: five, query: 'n eq 5', variation: hit}
    - {name: frac, query: 'n gt 4.5 and n lt 6', variation: other}
  defaultRule: {name: default, variation: miss}
q-big:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: big, query: 'big eq 9007199254740993', variation: hit}
    - {name: huge, query: 'big gt 1000000000000', variation: hit}
  defaultRule: {name: default, variation: miss}
q-in:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: tiers, query: 'tier in ["vip", "gold", "5"]', variation: hit}
    - {name: ns, query: 'n in [1, 2, 5]', variation: hit}
  defaultRule: {name: default, variation: miss}
q-pr:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: present, query: 'opt pr', variation: hit}
  defaultRule: {name: default, variation: miss}
q-nest:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: nested, query: 'obj.k eq "v"', variation: hit}
    - {name: deeper, query: 'obj.a.b eq 1', variation: hit}
  defaultRule: {name: default, variation: miss}
q-key:
  trackEvents: true
  variations: {hit: hit, miss: miss, alt: alt}
  targeting:
    - {name: tk, query: 'targetingKey eq "u1"', variation: hit}
    - {name: k, query: 'key eq "u2"', variation: alt}
  defaultRule: {name: default, variation: miss}
q-anon:
  trackEvents: true
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: anon, query: 'anonymous eq true', variation: hit}
  defaultRule: {name: default, variation: miss}
q-bool:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: on, query: 'on eq true', variation: hit}
    - {name: empty, query: 's eq ""', variation: hit}
  defaultRule: {name: default, variation: miss}
q-str:
  variations: {hit: hit, miss: miss}
  targeting:
    - {name: str, query: 'tier co "ip" or tier sw "go"', variation: hit}
  defaultRule: {name: default, variation: miss}
jl-tier:
  variations: {on: true, off: false}
  targeting:
    - name: jl
      query: '{"or": [{"==": [{"var": "tier"}, "vip"]}, {"in": [{"var": "n"}, [1, 2, 5]]}]}'
      variation: on
  defaultRule: {name: default, variation: off}
jl-key:
  variations: {on: true, off: false}
  targeting:
    - {name: jlk, query: '{"in": [{"var": "targetingKey"}, ["u1", "u2"]]}', variation: on}
    - {name: jla, query: '{"==": [{"var": "anonymous"}, true]}', variation: on}
  defaultRule: {name: default, variation: off}
seg-key:
  variations: {on: true, off: false}
  targeting:
    - {name: beta, query: 'targetingKey in segment("beta")', variation: on}
  defaultRule: {name: default, variation: off}
seg-attr:
  variations: {on: true, off: false}
  targeting:
    - {name: tierseg, query: 'tier in segment("beta")', variation: on}
    - {name: teamseg, query: 'team in segment("beta") and n gt 1', variation: on}
  defaultRule: {name: default, variation: off}
seg-json:
  variations: {on: true, off: false}
  targeting:
    - {name: segj, query: '{"inSegment": [{"var": "targetingKey"}, "beta"]}', variation: on}
  defaultRule: {name: default, variation: off}
pct-key:
  trackEvents: true
  variations: {a: a, b: b}
  defaultRule: {name: default, percentage: {a: 50, b: 50}}
pct-attr:
  variations: {a: a, b: b, c: c}
  bucketingKey: team
  defaultRule: {name: default, percentage: {a: 34, b: 33, c: 33}}
pct-rule:
  variations: {a: a, b: b}
  bucketingKey: team
  targeting:
    - {name: vip, query: 'tier eq "vip"', percentage: {a: 30, b: 70}}
  defaultRule: {name: default, variation: a}
progressive-flag:
  variations: {a: a, b: b}
  bucketingKey: team
  defaultRule:
    name: default
    progressiveRollout:
      initial: {variation: a, date: 2025-06-14T00:00:00Z}
      end: {variation: b, date: 2025-06-16T00:00:00Z}
scheduled-flag:
  variations: {old: old, new: new}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: old}
  defaultRule: {name: default, variation: old}
  scheduledRollout:
    - date: 2025-06-01T00:00:00Z
      defaultRule: {name: default, percentage: {old: 50, new: 50}}
    - date: 2030-01-01T00:00:00Z
      defaultRule: {name: default, variation: new}
experiment-flag:
  variations: {a: a, b: b}
  bucketingKey: team
  experimentation:
    start: 2025-06-01T00:00:00Z
    end: 2025-07-01T00:00:00Z
  defaultRule: {name: default, percentage: {a: 50, b: 50}}
experiment-over-flag:
  variations: {a: a, b: b}
  experimentation:
    start: 2020-06-01T00:00:00Z
    end: 2020-07-01T00:00:00Z
  defaultRule: {name: default, percentage: {a: 50, b: 50}}
static-flag:
  variations: {a: alpha, b: beta}
  defaultRule: {name: default, variation: a}
`

// parityEnrichment is merged into every context of the enriched rig: it wins over a request attribute of its name.
const parityEnrichment = "evaluation:\n  environment: prod\n" +
	"  contextEnrichment: {tier: gold, team: eu, n: 7, anonymous: true, enriched: 1.5}\n"

const parityBetaSegments = segHeaderYAML +
	"  - name: beta\n    members: [u1, u3, vip, gold, eu, alice, \"5\"]\n"

// parityAttr is one attribute of a request context: a name and the JSON text of its value.
type parityAttr struct{ name, raw string }

// parityValues are the JSON texts that a generated attribute takes, by attribute: every type of value that a client
// can send, the numbers that decode as an integer and the ones that do not, and the values of the reserved names.
var parityValues = map[string][]string{
	"tier": {
		`"vip"`, `"gold"`, `"basic"`, `""`, `5`, `5.0`, `null`, `true`, `["vip"]`, `{"k":"vip"}`, `"VIP"`, `"vıp"`,
	},
	"n": {
		`5`, `5.0`, `5.5`, `4.5`, `1`, `2`, `0`, `-0`, `-5`, `1e3`, `5e0`, `9007199254740993`, `1e30`, `"5"`, `null`,
		`true`, `5.000000000000001`,
	},
	"big":  {`9007199254740993`, `9007199254740992`, `9007199254740994`, `1e15`, `1e16`, `12345678901234567890`, `3.5`},
	"opt":  {`null`, `""`, `0`, `false`, `"x"`, `[]`, `{}`},
	"obj":  {`{"k":"v"}`, `{"k":"w"}`, `{"a":{"b":1}}`, `{"a":{"b":1.0}}`, `{"a":"b"}`, `[1,2]`, `"v"`, `null`, `{}`},
	"team": {`"eu"`, `"us"`, `"a"`, `""`, `7`, `7.5`, `true`, `null`, `["eu"]`, `"日本"`, `"u1"`},
	"anonymous": {
		`true`, `false`, `"true"`, `1`, `null`, `"yes"`,
	},
	"on":     {`true`, `false`, `"true"`, `1`, `null`},
	"s":      {`""`, `"x"`, `null`},
	"日本":     {`"x"`, `"y"`, `1`},
	"ключ":   {`"v"`, `null`, `""`},
	"key":    {`"u2"`, `"u1"`, `5`, `null`, `""`, `{"a":1}`},
	"enrich": {`"x"`},
	"semaphore": {
		`{"currentDateTime":"2025-06-15T12:00:00Z"}`, `{"currentDateTime":"2020-01-01T00:00:00Z"}`,
		`{"currentDateTime":"2031-01-01T00:00:00Z"}`, `{"currentDateTime":"not a date"}`,
		`{"flagList":["q-tier","q-key","static-flag","nope"]}`, `{"flagList":[]}`,
		`{"flagList":["pct-key"],"exporterMetadata":{"a":"b","n":1}}`, `"text"`, `null`,
	},
	"gofeatureflag": {
		`{"currentDateTime":"2031-01-01T00:00:00Z"}`, `{"flagList":["q-num","q-in"]}`, `{"flagList":["q-tier"]}`,
		`{"exporterMetadata":{"legacy":true}}`,
	},
	"Tier": {`"vip"`},
}

// parityKeys are the values of the targeting key (its JSON text); "-" is an absent key.
var parityKeys = []string{
	`"u1"`, `"u2"`, `"u3"`, `"vip"`, `"alice"`, `"user-` + "%d" + `"`, `""`, `"-"`, `5`, `null`, `true`, `{"a":1}`, `"日本"`,
	`"u1"`, `"u2"`,
}

// parityCase is one generated request context.
type parityCase struct {
	// attrs are the attributes in the order that they are sent, duplicates included.
	attrs []parityAttr
	// key is the JSON text of the targeting key, "" when it is not sent.
	key string
	// name is the targeting key as the legacy request carries it (a string, empty when the key is not one).
	name string
}

func generateParityCases(seed uint64) []parityCase {
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15)) //nolint:gosec // a fixed seed makes the corpus

	names := make([]string, 0, len(parityValues))
	for name := range parityValues {
		names = append(names, name)
	}

	slices.Sort(names)

	cases := make([]parityCase, 0, parityContexts)

	for i := range parityContexts {
		var current parityCase

		count := rng.IntN(len(names)/2 + 1)
		if i%25 == 0 {
			count = 0
		}

		for range count {
			name := names[rng.IntN(len(names))]
			values := parityValues[name]
			current.attrs = append(current.attrs, parityAttr{name: name, raw: values[rng.IntN(len(values))]})
		}

		// a fifth of the contexts send an attribute twice, and one sends the reserved names of the engine
		if i%5 == 0 && len(current.attrs) > 0 {
			dup := current.attrs[rng.IntN(len(current.attrs))]
			current.attrs = append(current.attrs, parityAttr{name: dup.name, raw: parityValues[dup.name][0]})
		}

		if i%11 == 0 {
			current.attrs = append(current.attrs,
				parityAttr{name: "targetingKey", raw: `"shadow"`}, parityAttr{name: "key", raw: `"u1"`})
		}

		key := strings.Replace(parityKeys[rng.IntN(len(parityKeys))], "%d", strconv.Itoa(i), 1)
		if key != `"-"` {
			current.key = key
		}

		if strings.HasPrefix(key, `"`) && key != `"-"` {
			current.name, _ = strconv.Unquote(key)
		}

		cases = append(cases, current)
	}

	return cases
}

func (c parityCase) fields() []string {
	fields := make([]string, 0, len(c.attrs)+1)
	if c.key != "" {
		fields = append(fields, `"targetingKey":`+c.key)
	}

	for _, attr := range c.attrs {
		fields = append(fields, strconv.Quote(attr.name)+":"+attr.raw)
	}

	return fields
}

// ofrep is the body of the OFREP requests.
func (c parityCase) ofrep() string { return `{"context":{` + strings.Join(c.fields(), ",") + `}}` }

// v1 is the body of the legacy evaluation requests.
func (c parityCase) v1() string {
	custom := make([]string, 0, len(c.attrs))
	for _, attr := range c.attrs {
		custom = append(custom, strconv.Quote(attr.name)+":"+attr.raw)
	}

	return `{"evaluationContext":{"key":` + strconv.Quote(c.name) + `,"custom":{` + strings.Join(custom, ",") +
		`}},"defaultValue":false}`
}

// parityRecord is what a request answered, for the golden file; a long body is kept as its digest.
type parityRecord struct {
	ETag        string `json:"etag,omitzero"`
	ContentType string `json:"contentType"`
	Body        string `json:"body,omitzero"`
	Digest      string `json:"sha256,omitzero"`
	Length      int    `json:"length,omitzero"`
	Status      int    `json:"status"`
}

func parityRecordOf(rec *httptest.ResponseRecorder, err error, digest bool) parityRecord {
	body := rec.Body.String()
	if err != nil {
		body += " | error: " + err.Error()
	}

	out := parityRecord{
		ETag: rec.Header().Get("ETag"), ContentType: rec.Header().Get(contentType), Status: rec.Code,
		Body: "", Digest: "", Length: 0,
	}

	if digest {
		sum := sha256.Sum256([]byte(body))
		out.Digest, out.Length = hex.EncodeToString(sum[:]), len(body)

		return out
	}

	out.Body = body

	return out
}

// parityEvents collects the feature events that the exporters of the rig are given.
type parityEvents struct {
	done chan struct{}
	list []string
	mu   sync.Mutex
}

func startParityEvents(rig *v2) *parityEvents {
	collector := &parityEvents{done: make(chan struct{}), list: nil, mu: sync.Mutex{}}

	go func() {
		defer close(collector.done)

		for event := range rig.events.got {
			event.CreationDate = 0

			text, err := jsonv2.Marshal(event, jsonkit.Wire())
			if err != nil {
				text = []byte("marshal error: " + err.Error())
			}

			collector.mu.Lock()
			collector.list = append(collector.list, string(text))
			collector.mu.Unlock()
		}
	}()

	return collector
}

// finish stops the exporters of the rig and returns the events in a fixed order.
func (e *parityEvents) finish(t *testing.T, rig *v2) []string {
	t.Helper()

	require.NoError(t, rig.core.Shutdown(t.Context()))
	close(rig.events.got)
	<-e.done

	e.mu.Lock()
	defer e.mu.Unlock()

	slices.Sort(e.list)

	return e.list
}

func newParityRig(t *testing.T, extra string) *v2 {
	t.Helper()

	rig := newV2With(t, &v2Options{flags: parityFlagsYAML, extra: extra})
	rig.segments = map[string][]byte{paritySegments: []byte(parityBetaSegments)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject}, SegmentSources: []string{paritySegments},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	return rig
}

// The answers of the evaluation endpoints for a context are the same whatever the code does with the context between
// the request and the rules: variation, value, reason, error code, metadata and the events of the exporters, for the
// contexts of every shape (types, big numbers, nulls, nested objects, reserved names, duplicates, a missing or
// non-string targeting key, the dates and the flag list of the reserved attribute), with and without the enrichment of
// the flag set. The golden files were recorded with the code before the context was shared between the request and
// the rules.
func TestContextParity_SameAnswersAsMain(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		want  string
		extra string
	}{
		{name: "plain", want: "parity_plain.json", extra: ""},
		{name: "enriched", want: "parity_enriched.json", extra: parityEnrichment},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newParityRig(t, tt.extra)
			collector := startParityEvents(rig)
			ends := newEndpoints(corehttp.NewAdapter(rig.source))
			flags := flagNames(parityFlagsYAML)
			cases := generateParityCases(20261205)

			got := map[string]parityRecord{}

			for i, current := range cases {
				prefix := fmt.Sprintf("[%03d] ", i)

				rec := httptest.NewRecorder()
				ends.bulk.ServeHTTP(rec, postBody(t, pathOFREPBulk, current.ofrep()))
				got[prefix+"ofrep bulk"] = parityRecordOf(rec, nil, true)

				rec = httptest.NewRecorder()
				err := ends.all.Handler(rec, postBody(t, pathAllFlags, current.v1()))
				got[prefix+"v1 all"] = parityRecordOf(rec, err, true)

				for j := range parityPerContext {
					flag := flags[(i*parityPerContext+j)%len(flags)]

					req := postBody(t, pathOFREPOne+flag, current.ofrep())
					req.SetPathValue("flagKey", flag)

					rec = httptest.NewRecorder()
					err = ends.one.Evaluate(rec, req)
					got[prefix+"ofrep "+flag] = parityRecordOf(rec, err, false)

					req = postBody(t, fmt.Sprintf(pathEval, flag), current.v1())
					req.SetPathValue("flagKey", flag)

					rec = httptest.NewRecorder()
					err = ends.eval.Handler(rec, req)
					got[prefix+"v1 "+flag] = parityRecordOf(rec, err, false)
				}
			}

			require.Greater(t, len(got), 400)

			got["events"] = parityRecord{Body: strings.Join(collector.finish(t, rig), "\n")}

			raw, err := jsonv2.Marshal(got, jsonkit.Indented("  "))
			require.NoError(t, err)

			fixture.Assert(t, fixturesFS, "parity/"+tt.want, append(raw, '\n'))
		})
	}
}

// The context of a request is only read by the evaluation of a flag: the answer of a flag in a bulk request is the
// answer of the single request for it, whatever the other flags of the request did before it, for 50 flags of the
// request in a row and for the same context asked again.
func TestContextParity_BulkEqualsSingles(t *testing.T) {
	t.Parallel()

	rig := newParityRig(t, "")
	ends := newEndpoints(corehttp.NewAdapter(rig.source))
	flags := flagNames(parityFlagsYAML)

	// 50 flags: the flag set's own, then more of the same
	list := make([]string, 0, 50)
	for i := range 50 {
		list = append(list, flags[i%len(flags)])
	}

	list = slices.Compact(slices.Sorted(slices.Values(list)))

	tests := []struct {
		name string
		body string
	}{
		{name: "mixed", body: `{"tier":"vip","n":5,"team":"eu","big":9007199254740993,"obj":{"k":"v"},"anonymous":true}`},
		{name: "floats", body: `{"tier":"gold","n":5.5,"team":7.5,"opt":null,"key":"u2"}`},
		{name: "empty", body: `{}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			withKey := `{"context":{"targetingKey":"u1",` + strings.TrimPrefix(tt.body, "{")
			if tt.body == "{}" {
				withKey = `{"context":{"targetingKey":"u1"}}`
			} else {
				withKey += `}`
			}

			for round := range 2 {
				rec := httptest.NewRecorder()
				ends.bulk.ServeHTTP(rec, postBody(t, pathOFREPBulk, withKey))
				require.Equal(t, http.StatusOK, rec.Code, "round %d", round)

				var bulk struct {
					Flags []struct {
						Key    string `json:"key"`
						Reason string `json:"reason"`
						Value  any    `json:"value"`
					} `json:"flags"`
				}

				require.NoError(t, jsonv2.Unmarshal(rec.Body.Bytes(), &bulk))
				require.GreaterOrEqual(t, len(bulk.Flags), len(list)-1)

				for _, item := range bulk.Flags {
					req := postBody(t, pathOFREPOne+item.Key, withKey)
					req.SetPathValue("flagKey", item.Key)

					one := httptest.NewRecorder()
					require.NoError(t, ends.one.Evaluate(one, req))

					var single struct {
						Reason string `json:"reason"`
						Value  any    `json:"value"`
					}

					require.NoError(t, jsonv2.Unmarshal(one.Body.Bytes(), &single))
					assert.Equal(t, single.Value, item.Value, "%s value", item.Key)
					assert.Equal(t, single.Reason, item.Reason, "%s reason", item.Key)
				}
			}
		})
	}
}

// Requests that carry the same context and run at once get the answers of a request that runs alone: with -race, a
// write to the context that other flags of the request read fails the test.
func TestContextParity_ConcurrentRequests(t *testing.T) {
	t.Parallel()

	rig := newParityRig(t, "")
	ends := newEndpoints(corehttp.NewAdapter(rig.source))
	body := `{"context":{"targetingKey":"u1","tier":"vip","n":5,"big":9007199254740993,"team":"eu","obj":{"k":"v"}}}`

	ask := func() string {
		rec := httptest.NewRecorder()
		ends.bulk.ServeHTTP(rec, postBody(t, pathOFREPBulk, body))

		single := httptest.NewRecorder()
		req := postBody(t, pathOFREPOne+"q-num", body)
		req.SetPathValue("flagKey", "q-num")
		_ = ends.one.Evaluate(single, req)

		return rec.Body.String() + "|" + single.Body.String()
	}

	want := ask()

	var group sync.WaitGroup

	for range 8 {
		group.Go(func() {
			for range 10 {
				assert.Equal(t, want, ask())
			}
		})
	}

	group.Wait()
}
