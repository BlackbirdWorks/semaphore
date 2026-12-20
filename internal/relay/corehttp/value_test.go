package corehttp_test

import (
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	ofrephandler "github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

const (
	richFlagsYAML = `
obj-flag:
  variations:
    A: {name: on, items: [1, 2.5, "x"], nested: {deep: true, none: null}, zeta: 1, alpha: 2}
    B: {}
  defaultRule: {variation: A}
arr-flag:
  variations:
    A: [1, "two", [3], {four: 4}, null]
    B: []
  defaultRule: {variation: A}
html-flag:
  variations:
    A: {s: "<script>alert(1)</script> & \u2028 \u2029 \u00e9 \t \" \\ ", "<k&>": 1}
    B: {"<>&": "\u2028"}
  defaultRule: {variation: A}
numbers-flag:
  variations:
    A: {int: 42, big: 9007199254740993, float: 3.14, exp: 1e21, small: 1e-7, negzero: -0.0, neg: -5, zero: 0.0,
        hundred: 100.0, huge: 1.7976931348623157e308}
    B: {floats: [0.1, 1e6, 1e-6, 123456789.125, 5e-324]}
  defaultRule: {variation: B}
unicode-flag:
  variations:
    A: {"h\u00e9llo": "w\u00f6rld", "\u65e5\u672c": "\u8a9e", "\U0001F600": "\U0001F389", "": "empty key"}
    B: {"\u65e5\u672c\u8a9e": ["\u65e5\u672c\u8a9e"]}
  defaultRule: {variation: A}
scalar-flag:
  variations: {A: "plain", B: "a <string> & more"}
  defaultRule: {variation: B}
number-flag:
  variations: {A: 42, B: 1.5e300}
  defaultRule: {variation: B}
null-flag:
  variations: {A: null, B: null}
  defaultRule: {variation: A}
empty-flag:
  variations: {A: {}, B: {a: {}}}
  defaultRule: {variation: A}
empty-array-flag:
  variations: {A: [], B: [[]]}
  defaultRule: {variation: B}
rule-flag:
  variations: {A: {tier: vip, list: [1, 2]}, B: {tier: other}}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: A}
  defaultRule: {variation: B}
bucket-flag:
  variations: {A: {bucket: a}, B: {bucket: b}}
  defaultRule:
    percentage: {A: 50, B: 50}
disabled-flag:
  disable: true
  variations: {A: {x: 1}, B: {y: 2}}
  defaultRule: {variation: A}
scheduled-over-flag:
  variations: {A: {v: 1, list: [1]}, B: {v: 2, list: [2]}}
  defaultRule: {variation: A}
  scheduledRollout:
    - date: 2022-01-01T00:00:00Z
      defaultRule: {variation: B}
scheduled-future-flag:
  variations: {A: {v: 1}, B: {v: 2}}
  defaultRule: {variation: A}
  scheduledRollout:
    - date: 2030-01-01T00:00:00Z
      defaultRule: {variation: B}
scheduled-values-flag:
  variations: {A: {v: 1}, B: {v: 2}}
  defaultRule: {variation: A}
  scheduledRollout:
    - date: 2022-01-01T00:00:00Z
      variations: {A: {v: "changed"}, B: {v: 3}}
experiment-flag:
  variations: {A: {on: true}, B: {on: false}}
  defaultRule: {variation: A}
  experimentation:
    start: 2025-06-10T00:00:00Z
    end: 2025-06-20T00:00:00Z
ramp-flag:
  variations: {A: {on: true}, B: {on: false}}
  defaultRule:
    progressiveRollout:
      initial: {variation: B, percentage: 0, date: 2025-06-01T00:00:00Z}
      end: {variation: A, percentage: 100, date: 2025-07-01T00:00:00Z}
`
	richHeld = "arr-flag/A arr-flag/B bucket-flag/A bucket-flag/B disabled-flag/A disabled-flag/B " +
		"empty-array-flag/A empty-array-flag/B empty-flag/A empty-flag/B experiment-flag/A experiment-flag/B " +
		"html-flag/A html-flag/B numbers-flag/A numbers-flag/B obj-flag/A obj-flag/B ramp-flag/A ramp-flag/B " +
		"rule-flag/A rule-flag/B unicode-flag/A unicode-flag/B"
)

// tierVIP is the tier attribute of the requests that the targeting rules of the flags match.
const tierVIP = "vip"

// plainSet is a flag set that keeps no encodings: it hides the ValueEncoder of the flag set it wraps, so the handlers
// encode every value per request, as every request did before the encodings were stored. It is the reference of the
// tests below. It forwards the other interfaces of the flag set that the handlers look for.
type plainSet struct {
	service.FlagSet

	ordered   service.OrderedEvaluator
	tagger    service.EvaluationTagger
	versioned service.ConfigVersioned
}

// valueGen draws the values of a flag set from a seeded source: the same seed gives the same flag set.
type valueGen struct {
	rng   *rand.Rand
	words []string
	nums  []float64
}

// answer is what a client receives.
type answer struct {
	contentType string
	etag        string
	body        string
	status      int
}

// endpoints are the handlers of the evaluation endpoints over a resolver.
type endpoints struct {
	eval *semaphore.FlagEval
	all  *semaphore.AllFlags
	bulk http.Handler
	one  ofrephandler.EvaluateCtrl
}

// evalContext is a context of the requests: its targeting key and its tier attribute (none for an empty one).
type evalContext struct {
	key, tier string
}

// The fixtures were captured with the test run on a checkout of the main branch before the value encodings existed:
// every response of the evaluation endpoints for the flag sets in testdata/fixtures/values, byte for byte.

type fixtureAnswer struct {
	ContentType string `json:"contentType"`
	ETag        string `json:"etag"`
	Body        string `json:"body"`
	Status      int    `json:"status"`
}

func newPlainSet(tb testing.TB, set service.FlagSet) plainSet {
	tb.Helper()

	ordered, isOrdered := set.(service.OrderedEvaluator)
	tagger, isTagger := set.(service.EvaluationTagger)
	versioned, isVersioned := set.(service.ConfigVersioned)
	require.True(tb, isOrdered && isTagger && isVersioned, "the flag set of the core has the optional interfaces")

	return plainSet{FlagSet: set, ordered: ordered, tagger: tagger, versioned: versioned}
}

func (p plainSet) EachFlagState(
	ctx context.Context, evalCtx ffcontext.Context, flags []string, visit service.StateVisitor,
) {
	p.ordered.EachFlagState(ctx, evalCtx, flags, visit)
}

func (p plainSet) EvaluationIdentity(flags []string) (service.EvaluationIdentity, bool) {
	return p.tagger.EvaluationIdentity(flags)
}

func (p plainSet) ConfigETag() string { return p.versioned.ConfigETag() }

func (p plainSet) ConfigModified() time.Time { return p.versioned.ConfigModified() }

func (p plainSet) ConfigSnapshot() uint64 { return p.versioned.ConfigSnapshot() }

func (p plainSet) ConfigStamp() string { return p.versioned.ConfigStamp() }

func newValueGen(seed uint64) *valueGen {
	return &valueGen{
		rng: rand.New(rand.NewPCG(seed, seed+1)),
		words: []string{
			"",
			"a",
			"<b>&amp;</b>",
			"\u2028\u2029",
			"\u00e9\u65e5\u672c\U0001F600",
			"quote\"back\\slash",
			"tab\tnl\n",
			"0",
			"true",
			"null",
		},
		nums: []float64{0, 1, -1, 0.1, 1e21, 1e-7, 123456789012, 3.0, 1.5e300, 100},
	}
}

// nested is a value of at most depth levels of objects and arrays.
func (g *valueGen) nested(depth int) any {
	kinds := 5
	if depth < 3 {
		kinds = 7
	}

	switch g.rng.IntN(kinds) {
	case 0:
		return g.rng.IntN(2) == 0
	case 1:
		return g.words[g.rng.IntN(len(g.words))]
	case 2:
		return g.nums[g.rng.IntN(len(g.nums))]
	case 3:
		return g.rng.IntN(1000) - 500
	case 4:
		return nil
	case 5:
		items := make([]any, g.rng.IntN(4))
		for i := range items {
			items[i] = g.nested(depth + 1)
		}

		return items
	default:
		object := map[string]any{}
		for range g.rng.IntN(5) {
			object[g.words[g.rng.IntN(len(g.words))]+strconv.Itoa(g.rng.IntN(5))] = g.nested(depth + 1)
		}

		return object
	}
}

// top is the value of a variation of a flag of the given kind: the variations of a flag have the same type.
func (g *valueGen) top(kind int) any {
	switch kind {
	case 0:
		return g.rng.IntN(2) == 0
	case 1:
		return g.words[g.rng.IntN(len(g.words))]
	case 2:
		return g.nums[g.rng.IntN(len(g.nums))] + 0.5
	case 3:
		return g.rng.IntN(1000) - 500
	case 4, 5:
		return map[string]any{"wrapped": g.nested(1), "second": g.nested(2)}
	default:
		return []any{g.nested(1), g.nested(2)}
	}
}

// generated is a flag set of random values, and the flag variations that must hold an encoding.
func generated(tb testing.TB, seed uint64) (string, []string) {
	tb.Helper()

	gen := newValueGen(seed)

	var (
		builder strings.Builder
		held    []string
	)

	for i := range 40 {
		name := fmt.Sprintf("gen-%02d", i)
		kind := gen.rng.IntN(8)

		fmt.Fprintf(&builder, "%s:\n  variations:\n", name)

		for _, variation := range []string{"A", "B"} {
			value := gen.top(kind)

			text, err := jsonv2.Marshal(value, jsonkit.Wire())
			require.NoError(tb, err)

			fmt.Fprintf(&builder, "    %s: %s\n", variation, text)

			switch value.(type) {
			case map[string]any, []any:
				held = append(held, name+"/"+variation)
			}
		}

		_, _ = builder.WriteString(
			"  targeting:\n    - {query: 'tier eq \"vip\"', variation: B}\n  defaultRule: {variation: A}\n",
		)
	}

	return builder.String(), held
}

func heldBy(tb testing.TB, resolver service.FlagSetResolver, flags []string) []string {
	tb.Helper()

	set, err := resolver.FlagSet(tenantKey)
	require.NoError(tb, err)

	enc, ok := set.(service.ValueEncoder)
	require.True(tb, ok, "the flag set stores encodings")

	var held []string

	for _, flag := range flags {
		for _, variation := range []string{"A", "B"} {
			if enc.EncodedValue(flag, variation).Held() {
				held = append(held, flag+"/"+variation)
			}
		}
	}

	slices.Sort(held)

	return held
}

// A flag set that stores the encodings of its object and array values answers every evaluation endpoint with the same
// bytes (and the same headers, the ETag of the bulk answer included) as one that encodes every value per request.
func TestValueEncoding_SameBytes(t *testing.T) {
	t.Parallel()

	bigString := strings.Repeat("x", 70<<10)
	genYAML, genHeld := generated(t, 7)
	otherGenYAML, otherGenHeld := generated(t, 99)

	tests := []struct {
		name     string
		yaml     string
		wantHeld []string
		// raw feeds the flags to the engine without the checks of the flag data, for the flags that they refuse
		raw bool
	}{
		{name: "values of every kind and the flags that change them", yaml: richFlagsYAML,
			wantHeld: strings.Fields(richHeld), raw: true},
		{name: "generated values", yaml: genYAML, wantHeld: genHeld},
		{name: "other generated values", yaml: otherGenYAML, wantHeld: otherGenHeld},
		{
			name:     "value larger than the limit is encoded by the request",
			yaml:     "big-flag:\n  variations: {A: {s: \"" + bigString + "\"}, B: {s: small}}\n  defaultRule: {variation: A}\n",
			wantHeld: []string{"big-flag/B"},
		},
		{name: "object with keys that are not strings has no encoding",
			yaml:     "odd-flag:\n  variations: {A: {1: one, 2: two}, B: {x: 1}}\n  defaultRule: {variation: A}\n",
			wantHeld: []string{"odd-flag/B"}, raw: true},
	}

	contexts := []evalContext{{key: "u1", tier: tierVIP}, {key: "u2"}, {key: "u3", tier: "basic"}, {}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2With(t, &v2Options{flags: tt.yaml, raw: tt.raw})
			adapter := corehttp.NewAdapter(rig.source)
			flags := flagNames(tt.yaml)
			want := slices.Clone(tt.wantHeld)
			slices.Sort(want)

			assert.Equal(t, want, heldBy(t, adapter, flags), "the variations that hold an encoding")

			set, err := adapter.FlagSet(tenantKey)
			require.NoError(t, err)

			plain := ask(t, newEndpoints(&relaymock.Resolver{Set: newPlainSet(t, set)}), flags, contexts)
			spliced := ask(t, newEndpoints(adapter), flags, contexts)

			require.Len(t, spliced, len(plain))

			for request, wantAnswer := range plain {
				assert.Equal(t, wantAnswer, spliced[request], request)
			}

			assert.NotEmpty(t, plain["[u1|vip] ofrep bulk"].etag, "the bulk answer has a tag")
		})
	}
}

// The tags of the bulk answers of a generation are the ones that the relay computed before the encodings were stored
// (the literals were taken from the code that encodes every value per request): a client that holds one, and a replica
// that has not been upgraded yet, keep agreeing with this relay.
func TestValueEncoding_TagsOfARollingUpgrade(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		body    string
		wantTag string
	}{
		{
			name: "every flag, a context with a tier", body: `{"context":{"targetingKey":"u1","tier":"vip"}}`,
			wantTag: `"1655-107c3360f3b6f0b53060881c8228dd457226352b"`,
		},
		{
			name: "every flag, a context without a tier", body: `{"context":{"targetingKey":"u2"}}`,
			wantTag: `"1647-a6e07695ef65d29e35b908c961b48441d6658fae"`,
		},
		{
			name:    "three flags",
			body:    evalContext{key: "u1", tier: "vip"}.ofrep([]string{"obj-flag", "arr-flag", "html-flag"}),
			wantTag: `"420-5b56f24021c889fdb6325156fcc61c14d7ac84f5"`,
		},
	}

	rig := newV2With(t, &v2Options{flags: richFlagsYAML, raw: true})

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			status, header, _ := bulkPost(t, rig, tenantKey, tt.body, "")

			assert.Equal(t, http.StatusOK, status)
			assert.Equal(t, tt.wantTag, header.Get("ETag"))
		})
	}
}

// genFlagsYAML is a flag set whose every value carries the number of its generation.
func genFlagsYAML(gen int) string {
	var builder strings.Builder

	for i := range 20 {
		fmt.Fprintf(&builder, "f-%02d:\n  variations:\n    A: {gen: %d, flag: %d, list: [%d, \"<%d>\"]}\n"+
			"    B: {gen: %d}\n  defaultRule: {variation: A}\n", i, gen, i, gen, gen, gen)
	}

	return builder.String()
}

// assertOneGeneration checks that the answer has the value of each of the 20 flags, all of one generation. It
// reports whether the checks passed.
func assertOneGeneration(t *testing.T, genMark *regexp.Regexp, body string) bool {
	t.Helper()

	marks := genMark.FindAllStringSubmatch(body, -1)
	if !assert.Len(t, marks, 20, "the value of each of the 20 flags") {
		return false
	}

	for _, mark := range marks {
		if !assert.Equal(t, marks[0][1], mark[1], "every flag of a request is of one generation") {
			return false
		}
	}

	return true
}

// A request holds one generation for its whole life, and the encodings of a retired generation are never changed: the
// requests that run while the flags are swapped over and over answer every flag from the same generation, and the
// encoding that a retired flag set holds is still what it was. Run with -race, it also fails on a data race.
func TestValueEncoding_ReloadWhileEvaluating(t *testing.T) {
	t.Parallel()

	const swaps = 12

	rig := newV2With(t, &v2Options{flags: genFlagsYAML(1)})
	adapter := corehttp.NewAdapter(rig.source)
	endpoints := newEndpoints(adapter)

	retired, err := adapter.FlagSet(tenantKey)
	require.NoError(t, err)

	held := encodingOf(t, retired, "f-00", "A")
	require.True(t, held.Held())

	wantRetired, err := held.MarshalJSON()
	require.NoError(t, err)

	wantRetired = slices.Clone(wantRetired)

	stop := make(chan struct{})

	t.Cleanup(func() {
		select {
		case <-stop:
		default:
			close(stop)
		}
	})

	var wg sync.WaitGroup

	genMark := regexp.MustCompile(`"gen":(\d+)`)

	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}

				rec := httptest.NewRecorder()
				endpoints.bulk.ServeHTTP(rec, postBody(t, pathOFREPBulk, `{"context":{"targetingKey":"u"}}`))

				if !assertOneGeneration(t, genMark, rec.Body.String()) {
					return
				}
			}
		})
	}

	for gen := 2; gen <= swaps; gen++ {
		rig.flags[flagsObject] = []byte(genFlagsYAML(gen))
		rig.publish(t)
		rig.poll(t)
	}

	close(stop)
	wg.Wait()

	latest, err := adapter.FlagSet(tenantKey)
	require.NoError(t, err)

	current := encodingOf(t, latest, "f-00", "A")
	currentJSON, err := current.MarshalJSON()
	require.NoError(t, err)

	retiredJSON, err := held.MarshalJSON()
	require.NoError(t, err)

	assert.JSONEq(
		t,
		`{"gen":12,"flag":0,"list":[12,"<12>"]}`,
		string(currentJSON),
		"the new generation encodes its values",
	)
	assert.JSONEq(t, string(wantRetired), string(retiredJSON), "the retired generation keeps its bytes")
	assert.JSONEq(
		t,
		`{"gen":1,"flag":0,"list":[1,"<1>"]}`,
		string(retiredJSON),
		"the retired generation keeps its values",
	)

	rec := httptest.NewRecorder()
	endpoints.bulk.ServeHTTP(rec, postBody(t, pathOFREPBulk, `{"context":{"targetingKey":"u"}}`))
	assert.Contains(t, rec.Body.String(), `"gen":12`, "a request after the swaps is answered by the last generation")
}

// encodingOf is the encoding that a flag set holds for a variation.
func encodingOf(tb testing.TB, set service.FlagSet, flag, variation string) flagstate.EncodedValue {
	tb.Helper()

	enc, ok := set.(service.ValueEncoder)
	require.True(tb, ok, "the flag set stores encodings")

	return enc.EncodedValue(flag, variation)
}

func encodedOf(tb testing.TB, resolver service.FlagSetResolver, apiKey, flag string) string {
	tb.Helper()

	set, err := resolver.FlagSet(apiKey)
	require.NoError(tb, err)

	encoded := encodingOf(tb, set, flag, "A")
	if !encoded.Held() {
		return ""
	}

	raw, err := encoded.MarshalJSON()
	require.NoError(tb, err)

	return string(raw)
}

// The encodings follow the flags through every way a flag set is made of objects: a later source wins on a duplicate
// flag (and its encoding replaces the earlier one, or leaves none), the public flag set merges the flag sets that have
// no key, a flag that the next generation leaves unchanged keeps its encoding and one that it makes invalid keeps the
// last good flag with its encoding.
func TestValueEncoding_FlagSetsOfObjects(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{flags: "seed:\n  variations: {A: {s: 1}}\n  defaultRule: {variation: A}\n"})
	adapter := corehttp.NewAdapter(rig.source)

	const (
		objA = "shared:\n  variations: {A: {from: a, list: [1]}}\n  defaultRule: {variation: A}\n" +
			"only-a:\n  variations: {A: {a: 1}}\n  defaultRule: {variation: A}\n" +
			"stable:\n  variations: {A: {stable: true}}\n  defaultRule: {variation: A}\n"
		objB = "shared:\n  variations: {A: \"a string wins\"}\n  defaultRule: {variation: A}\n" +
			"only-b:\n  variations: {A: [\"b\"]}\n  defaultRule: {variation: A}\n"
		objC = "only-c:\n  variations: {A: {c: 1}}\n  defaultRule: {variation: A}\n"
	)

	rig.flags = map[string][]byte{flagsObject: []byte(objA), "flags-b": []byte(objB), "flags-c": []byte(objC)}
	rig.sets = []flagspec.FlagSet{
		{Name: "tenant", Sources: []string{flagsObject, "flags-b"}, APIKeys: []string{tenantKey}},
		{Name: "pub-a", Sources: []string{flagsObject}},
		{Name: "pub-c", Sources: []string{"flags-c"}},
	}
	rig.publish(t)
	rig.poll(t)

	tests := []struct {
		name, key, flag, wantEncoded string
	}{
		{name: "later source wins with a value that has none", key: tenantKey, flag: nameShared},
		{name: "earlier source", key: tenantKey, flag: "only-a", wantEncoded: `{"a":1}`},
		{name: "later source", key: tenantKey, flag: "only-b", wantEncoded: `["b"]`},
		{name: "public flag of the first flag set", key: "", flag: "shared", wantEncoded: `{"from":"a","list":[1]}`},
		{name: "public flag of the second flag set", key: "", flag: "only-c", wantEncoded: `{"c":1}`},
		{name: "unknown flag", key: tenantKey, flag: "nothing"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantEncoded, encodedOf(t, adapter, tt.key, tt.flag))
		})
	}

	// the next generation changes another flag of the object, and breaks one (a variation with a type of its own)
	rig.flags[flagsObject] = []byte(objA + "added:\n  variations: {A: {added: 1}}\n  defaultRule: {variation: A}\n")
	rig.publish(t)
	rig.poll(t)

	assert.Equal(t, `{"stable":true}`, encodedOf(t, adapter, tenantKey, "stable"), "a flag that did not change")
	assert.Equal(t, `{"added":1}`, encodedOf(t, adapter, tenantKey, "added"), "a flag that was added")

	rig.flags[flagsObject] = []byte(
		objA + "added:\n  variations: {A: {added: 2}, B: 1}\n  defaultRule: {variation: A}\n",
	)
	rig.refreshWithoutChange(t)

	// the flag is invalid on its own (variations of two types): the flag check refuses the flag file as a whole and
	// the flag set keeps the last good file, so no new generation comes and the new value {"added":2} would show if
	// the flag were taken
	assert.Equal(
		t,
		`{"added":1}`,
		encodedOf(t, adapter, tenantKey, "added"),
		"an invalid flag keeps the last good one",
	)
	assert.Equal(t, `{"stable":true}`, encodedOf(t, adapter, tenantKey, "stable"), "the other flags are served")
}

// The encodings of an object are bounded: a value larger than the limit is left out, and so is every value after the
// bytes of the object reach the budget, in key order, whatever the order of the variations.
func TestValueEncoding_Budget(t *testing.T) {
	t.Parallel()

	const (
		flagCount  = 300
		valueBytes = 60000
		// the encoding of {"s":"<<<"} is valueBytes + 8 (a "<" is encoded with six bytes, "\u003c", the 10000 of the
		// object are 60000), the budget of an object is 16 MiB
		wantHeld = (16 << 20) / (valueBytes + 8)
	)

	value := strings.Repeat("<", valueBytes/6)

	var builder strings.Builder

	for i := range flagCount {
		fmt.Fprintf(&builder, "flag-%03d:\n  variations: {A: {s: \"%s\"}}\n  defaultRule: {variation: A}\n", i, value)
	}

	rig := newV2With(t, &v2Options{flags: builder.String()})
	adapter := corehttp.NewAdapter(rig.source)

	var held []string

	for i := range flagCount {
		if encodedOf(t, adapter, tenantKey, fmt.Sprintf("flag-%03d", i)) != "" {
			held = append(held, fmt.Sprintf("flag-%03d", i))
		}
	}

	require.Len(t, held, wantHeld, "the flags that hold an encoding")
	assert.Equal(t, "flag-000", held[0])
	assert.Equal(t, fmt.Sprintf("flag-%03d", wantHeld-1), held[len(held)-1], "the first flags in key order")
}

// Capabilities states what the stub has: nothing of the flag set it wraps.
func (p plainSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Ordered: p, Tagger: p, Versioned: p}
}

func newEndpoints(resolver service.FlagSetResolver) *endpoints {
	// these endpoints are read with the date of the evaluation in the context of a request
	ctrl := ofrephandler.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrephandler.EventStream{},
		ofrephandler.WithAllowContextDateTime(true))
	allowDate := semaphore.WithAllowContextDateTime(true)

	return &endpoints{
		bulk: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			err := ctrl.BulkEvaluate(w, r)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)

				return
			}
		}),
		one:  ctrl,
		eval: semaphore.NewFlagEval(resolver, &metric.Metrics{}, allowDate),
		all:  semaphore.NewAllFlags(resolver, &metric.Metrics{}, allowDate),
	}
}

func record(rec *httptest.ResponseRecorder) answer {
	return answer{
		status: rec.Code, contentType: rec.Header().Get(contentType), etag: rec.Header().Get("ETag"),
		body: rec.Body.String(),
	}
}

func postBody(tb testing.TB, target, body string) *http.Request {
	tb.Helper()

	req := httptest.NewRequestWithContext(tb.Context(), http.MethodPost, target, strings.NewReader(body))
	req.Header.Set(contentType, "application/json")
	req.Header.Set(xAPIKey, tenantKey)

	return req
}

// ofrep is the OFREP context object, v1 the user of the version 1 requests (with the flag list, when there is one).
func (c evalContext) ofrep(list []string) string {
	fields := []string{}
	if c.key != "" {
		fields = append(fields, `"targetingKey":`+strconv.Quote(c.key))
	}

	if c.tier != "" {
		fields = append(fields, `"tier":`+strconv.Quote(c.tier))
	}

	if list != nil {
		fields = append(fields, `"semaphore":{"flagList":`+quoteAll(list)+`}`)
	}

	return `{"context":{` + strings.Join(fields, ",") + `}}`
}

func (c evalContext) v1(list []string) string {
	custom := []string{}
	if c.tier != "" {
		custom = append(custom, `"tier":`+strconv.Quote(c.tier))
	}

	if list != nil {
		custom = append(custom, `"semaphore":{"flagList":`+quoteAll(list)+`}`)
	}

	return `{"evaluationContext":{"key":` + strconv.Quote(c.key) + `,"custom":{` + strings.Join(custom, ",") +
		`}},"defaultValue":false}`
}

// quoteAll is the JSON array of the strings.
func quoteAll(values []string) string {
	quoted := make([]string, len(values))
	for i, value := range values {
		quoted[i] = strconv.Quote(value)
	}

	return "[" + strings.Join(quoted, ",") + "]"
}

// ask sends every evaluation request of the tests to the endpoints and returns the answers by request: the bulk
// requests (all flags, a list of flags and a list with a name that is not a flag), and for each flag and each context
// the OFREP, version 1 and all flags answers.
func ask(tb testing.TB, ends *endpoints, flags []string, contexts []evalContext) map[string]answer {
	tb.Helper()

	got := map[string]answer{}

	unknown := append(slices.Clone(flags), "no-such-flag")

	for _, user := range contexts {
		prefix := fmt.Sprintf("[%s|%s] ", user.key, user.tier)

		rec := httptest.NewRecorder()
		ends.bulk.ServeHTTP(rec, postBody(tb, pathOFREPBulk, user.ofrep(nil)))
		got[prefix+"ofrep bulk"] = record(rec)

		rec = httptest.NewRecorder()
		ends.bulk.ServeHTTP(rec, postBody(tb, pathOFREPBulk, user.ofrep(unknown)))
		got[prefix+"ofrep bulk list"] = record(rec)

		rec = httptest.NewRecorder()
		require.NoError(tb, ends.all.Handler(rec, postBody(tb, pathAllFlags, user.v1(nil))))
		got[prefix+"v1 all"] = record(rec)

		rec = httptest.NewRecorder()
		require.NoError(tb, ends.all.Handler(rec, postBody(tb, pathAllFlags, user.v1(unknown))))
		got[prefix+"v1 all list"] = record(rec)

		for _, flag := range unknown {
			req := postBody(tb, pathOFREPOne+flag, user.ofrep(nil))
			req.SetPathValue("flagKey", flag)

			rec = httptest.NewRecorder()
			err := ends.one.Evaluate(rec, req)
			got[prefix+"ofrep "+flag] = answerOrError(rec, err)

			req = postBody(tb, fmt.Sprintf(pathEval, flag), user.v1(nil))
			req.SetPathValue("flagKey", flag)

			rec = httptest.NewRecorder()
			err = ends.eval.Handler(rec, req)
			got[prefix+"v1 "+flag] = answerOrError(rec, err)
		}
	}

	return got
}

// answerOrError is the answer of a handler: an error of the handler is part of it (the same error, whatever the path).
func answerOrError(rec *httptest.ResponseRecorder, err error) answer {
	out := record(rec)
	if err != nil {
		out.body += " | error: " + err.Error()
	}

	return out
}

func flagNames(flagsYAML string) []string {
	var names []string

	for line := range strings.SplitSeq(flagsYAML, "\n") {
		if strings.HasSuffix(line, ":") && !strings.HasPrefix(line, " ") {
			names = append(names, strings.TrimSuffix(line, ":"))
		}
	}

	return names
}

// TestValueEncoding_FixturesFromMain compares the answers of the endpoints with the answers that the code before the
// stored encodings gave for the same flag sets: numbers (above 2^53, exponents, -0), key order, escapes, line
// separators, nesting, empty values, nulls, YAML timestamps, binary and merge keys, values that do not encode (NaN,
// keys that are not strings), a duplicate key, and the flags that are never stored (scheduled, disabled, experiment,
// progressive rollout).
func TestValueEncoding_FixturesFromMain(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		flags     string
		responses string
		// raw feeds the flags to the engine without the checks of the flag data: the fixtures that the checks refuse
		raw bool
	}{
		{name: "rich", flags: "rich.yaml", responses: "rich.responses.json", raw: true},
		{name: "odd", flags: "odd.yaml", responses: "odd.responses.json", raw: true},
		{name: "dup", flags: "dup.yaml", responses: "dup.responses.json", raw: true},
		// the same values as rich that the checks accept: the answers of the whole new path, byte for byte
		{name: "valid", flags: "valid.yaml", responses: "valid.responses.json"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			yaml := fixture.ReadString(t, fixturesFS, path.Join("values", tt.flags))

			rig := newV2With(t, &v2Options{flags: yaml, raw: tt.raw})
			ends := newEndpoints(corehttp.NewAdapter(rig.source))
			contexts := []evalContext{{key: "user-1", tier: tierVIP}, {key: "user-2", tier: "basic"}, {}}

			got := map[string]fixtureAnswer{}
			for name, a := range ask(t, ends, flagNames(yaml), contexts) {
				got[name] = fixtureAnswer{ContentType: a.contentType, ETag: a.etag, Body: a.body, Status: a.status}
			}

			raw, err := jsonv2.Marshal(got, jsonkit.Indented("  "))
			require.NoError(t, err)

			fixture.Assert(t, fixturesFS, path.Join("values", tt.responses), append(raw, '\n'))
		})
	}
}
