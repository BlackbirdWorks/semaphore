package flagruntime_test

import (
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

const (
	flagsAName  = "flags-a"
	arraysFlag  = "arrays"
	objectsFlag = "objects"
)

const encodedFlags = `
objects:
  variations: {A: {b: 2, a: [1, "<"]}, B: {z: null}}
  defaultRule: {variation: A}
arrays:
  variations: {A: [1, {k: v}], B: []}
  defaultRule: {variation: A}
scalars:
  variations: {A: text, B: other}
  defaultRule: {variation: A}
scheduled:
  variations: {A: {v: 1}, B: {v: 2}}
  defaultRule: {variation: A}
  scheduledRollout:
    - date: 2022-01-01T00:00:00Z
      defaultRule: {variation: B}
`

func yamlObject(text string) flagruntime.Object {
	return obj(flagruntime.KindFlags, []byte(text))
}

func encodedOf(set *flagruntime.FlagSet, flag, variation string) string {
	encoded := set.EncodedValue(flag, variation)
	if !encoded.Held() {
		return ""
	}

	raw, err := encoded.MarshalJSON()
	if err != nil {
		return err.Error()
	}

	return string(raw)
}

// A flag set holds the encoding of the object and array values of its flags, made when the flags were loaded, and
// of no other value; the encodings of a flags object are the ones of every flag set that lists it.
func TestFlagSet_EncodedValue(t *testing.T) {
	t.Parallel()

	harness := routeRig(t, slog.DiscardHandler, content(1, objs{
		flagsAName: yamlObject(encodedFlags),
		"flags-b":  yamlObject("later:\n  variations: {A: {l: 1}}\n  defaultRule: {variation: A}\n"),
		setsName: setsObj(t,
			fset("one", src(flagsAName), keyA),
			fset("two", src(flagsAName, "flags-b"), keyB)),
	}))

	run := harness.holder.Load()

	tests := []struct {
		name, key, flag, variation, want string
	}{
		{name: "an object", key: keyA, flag: objectsFlag, variation: "A", want: `{"a":[1,"\u003c"],"b":2}`},
		{name: "object with a null", key: keyA, flag: objectsFlag, variation: "B", want: `{"z":null}`},
		{name: "array", key: keyA, flag: arraysFlag, variation: "A", want: `[1,{"k":"v"}]`},
		{name: "empty array", key: keyA, flag: arraysFlag, variation: "B", want: `[]`},
		{name: "scalar", key: keyA, flag: "scalars", variation: "A"},
		{name: "flag with scheduled steps", key: keyA, flag: "scheduled", variation: "A"},
		{name: "unknown variation", key: keyA, flag: objectsFlag, variation: "C"},
		{name: "unknown flag", key: keyA, flag: "nothing", variation: "A"},
		{name: "flag of the second flag set", key: keyB, flag: arraysFlag, variation: "A", want: `[1,{"k":"v"}]`},
		{name: "flag of a later source", key: keyB, flag: "later", variation: "A", want: `{"l":1}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set, route := run.Route(tt.key)
			require.Equal(t, flagruntime.RouteFlagSet, route)

			assert.Equal(t, tt.want, encodedOf(set, tt.flag, tt.variation))
		})
	}
}

// EncodedBytes is what the encodings of the flag set hold: the bytes of every stored value, none for a flag set that
// stores nothing.
func TestFlagSet_EncodedBytes(t *testing.T) {
	t.Parallel()

	harness := routeRig(t, slog.DiscardHandler, content(1, objs{
		flagsAName: yamlObject(encodedFlags),
		"flags-b":  yamlObject("plain:\n  variations: {A: 1}\n  defaultRule: {variation: A}\n"),
		setsName: setsObj(t,
			fset("objects", src(flagsAName), keyA),
			fset("plain", src("flags-b"), keyB),
			fset("none", src("nothing"), "key-none")),
	}))

	run := harness.holder.Load()

	tests := []struct {
		name, key string
		want      int
	}{
		{
			name: "flag set with objects and arrays",
			key:  keyA,
			want: len(`{"a":[1,"\u003c"],"b":2}`) + len(`{"z":null}`) +
				len(`[1,{"k":"v"}]`) + len(`[]`),
		},
		{name: "flag set of scalars", key: keyB},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set, route := run.Route(tt.key)
			require.Equal(t, flagruntime.RouteFlagSet, route)
			assert.Equal(t, tt.want, set.EncodedBytes())
		})
	}

	// the status of an object reports what the encodings of its flags hold, once for the object, whatever number of
	// flag sets lists it
	assert.Equal(t, len(`{"a":[1,"\u003c"],"b":2}`)+len(`{"z":null}`)+len(`[1,{"k":"v"}]`)+len(`[]`),
		run.Status.Objects[flagsAName].EncodedBytes)
	assert.Zero(t, run.Status.Objects["flags-b"].EncodedBytes)

	var none *flagruntime.FlagSet

	assert.False(t, none.EncodedValue("a", "A").Held(), "no flag set holds nothing")
}

func bigFlag(name, extra string) string {
	return fmt.Sprintf("%s:\n  variations: {A: {s: %q}%s}\n  defaultRule: {variation: A}\n",
		name, strings.Repeat("<", bigValueChars), extra)
}

const (
	// the encoding of {"s":"<<<"} is the six bytes of {"s":" and the two of "}, and six bytes for each "<".
	bigValueChars = 10000
	bigValueBytes = 6*bigValueChars + 8
	// a flags object may hold 16 MiB of encodings.
	encodedBudget = 16 << 20
)

// A build encodes the object and array values of the flags that are new or changed. A flag that did not change keeps
// its encodings, and a flag that was rejected keeps the ones of its last good definition: neither is encoded again.
// What an object holds, carried encodings included, stays within the budget of the object.
func TestBuilder_Build_Encodings(t *testing.T) {
	t.Parallel()

	const oneEach = "a:\n  variations: {A: {x: 1}, B: {w: 2}}\n  defaultRule: {variation: A}\n" +
		"b:\n  variations: {A: {y: 1}}\n  defaultRule: {variation: A}\n"

	var manyNew strings.Builder

	for i := range 300 {
		_, _ = manyNew.WriteString(bigFlag(fmt.Sprintf("f-%03d", i), ""))
	}

	tests := []struct {
		name, first, second string
		wantFirst           int
		wantSecond          int
		wantBytes           int
	}{
		{
			name: "first load", first: oneEach, second: oneEach,
			wantFirst: 3, wantSecond: 0, wantBytes: len(`{"x":1}`) + len(`{"w":2}`) + len(`{"y":1}`),
		},
		{
			name: "another flag is added", first: oneEach, second: oneEach + "c:\n  variations: {A: {z: 1}}\n" +
				"  defaultRule: {variation: A}\n",
			wantFirst: 3, wantSecond: 1,
			wantBytes: len(`{"x":1}`) + len(`{"w":2}`) + len(`{"y":1}`) + len(`{"z":1}`),
		},
		{
			name: "one flag changes", first: oneEach, second: strings.Replace(oneEach, "{y: 1}", "{y: 22}", 1),
			wantFirst: 3, wantSecond: 1, wantBytes: len(`{"x":1}`) + len(`{"w":2}`) + len(`{"y":22}`),
		},
		{
			name:       "a flag is rejected",
			first:      oneEach,
			second:     strings.Replace(oneEach, "{y: 1}}", "{y: 22}, B: 1}", 1),
			wantFirst:  3,
			wantSecond: 0,
			wantBytes:  len(`{"x":1}`) + len(`{"w":2}`) + len(`{"y":1}`),
		},
		{
			// 300 new flags and a rejected one that keeps its encoding: the kept bytes are part of the budget
			name:      "rejected flag is part of the budget",
			first:     bigFlag("r", ""),
			second:    bigFlag("r", ", B: 1") + manyNew.String(),
			wantFirst: 1, wantSecond: 300, wantBytes: 279 * bigValueBytes,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
			load := func(text string) *flagruntime.Content {
				return content(1, objs{
					flagsAName: yamlObject(text),
					setsName:   setsObj(t, fset("one", src(flagsAName), keyA)),
				})
			}

			first := buildCommitted(t, builder, load(tt.first))
			assert.Equal(t, tt.wantFirst, first.Stats.Encoded, "the first build")

			second := buildCommitted(t, builder, load(tt.second))
			assert.Equal(t, tt.wantSecond, second.Stats.Encoded, "the second build")

			held := second.Runtime.Status.Objects[flagsAName].EncodedBytes
			assert.Equal(t, tt.wantBytes, held, "what the object holds")
			assert.LessOrEqual(t, held, encodedBudget)

			set := second.Runtime.FlagSets["one"]
			require.NotNil(t, set)
			assert.Equal(t, tt.wantBytes, set.EncodedBytes(), "what the flag set holds")
		})
	}
}
