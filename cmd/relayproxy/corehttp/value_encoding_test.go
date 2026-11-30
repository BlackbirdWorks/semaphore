package corehttp_test

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/ffcontext"
	"github.com/blackbirdworks/semaphore/internal/flagstate"
)

// plainSet is a flag set that keeps no encodings: it hides the ValueEncoder of the flag set it wraps, so the handlers
// encode every value per request, as every request did before the encodings were stored. It is the reference of the
// tests below. It forwards the other interfaces of the flag set that the handlers look for.
type plainSet struct {
	service.FlagSet

	ordered   service.OrderedEvaluator
	tagger    service.EvaluationTagger
	versioned service.ConfigVersioned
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

// valueGen draws the values of a flag set from a seeded source: the same seed gives the same flag set.
type valueGen struct {
	rng   *rand.Rand
	words []string
	nums  []float64
}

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

			text, err := json.Marshal(value)
			require.NoError(tb, err)

			fmt.Fprintf(&builder, "    %s: %s\n", variation, text)

			switch value.(type) {
			case map[string]any, []any:
				held = append(held, name+"/"+variation)
			}
		}

		builder.WriteString(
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

// genFlagsYAML is a flag set whose every value carries the number of its generation.
func genFlagsYAML(gen int) string {
	var builder strings.Builder

	for i := range 20 {
		fmt.Fprintf(&builder, "f-%02d:\n  variations:\n    A: {gen: %d, flag: %d, list: [%d, \"<%d>\"]}\n"+
			"    B: {gen: %d}\n  defaultRule: {variation: A}\n", i, gen, i, gen, gen, gen)
	}

	return builder.String()
}

// A request holds one generation for its whole life, and the encodings of a retired generation are never changed: the
// requests that run while the flags are swapped over and over answer every flag from the same generation, and the
// encoding that a retired flag set holds is still what it was. Run with -race, it also fails on a data race.
func TestValueEncoding_ReloadWhileEvaluating(t *testing.T) {
	t.Parallel()

	const swaps = 12

	rig := newV2With(t, &v2Options{flags: genFlagsYAML(1)})
	adapter := corehttp.NewAdapter(rig.core)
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

				marks := genMark.FindAllStringSubmatch(rec.Body.String(), -1)
				if !assert.Len(t, marks, 20, "the value of each of the 20 flags") {
					return
				}

				for _, mark := range marks {
					if !assert.Equal(t, marks[0][1], mark[1], "every flag of a request is of one generation") {
						return
					}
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
	adapter := corehttp.NewAdapter(rig.core)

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
