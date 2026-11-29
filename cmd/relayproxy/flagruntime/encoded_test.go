package flagruntime_test

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
)

const (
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
		"flags-a": yamlObject(encodedFlags),
		"flags-b": yamlObject("later:\n  variations: {A: {l: 1}}\n  defaultRule: {variation: A}\n"),
		setsName: setsObj(t,
			fset("one", src("flags-a"), keyA),
			fset("two", src("flags-a", "flags-b"), keyB)),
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
		"flags-a": yamlObject(encodedFlags),
		"flags-b": yamlObject("plain:\n  variations: {A: 1}\n  defaultRule: {variation: A}\n"),
		setsName: setsObj(t,
			fset("objects", src("flags-a"), keyA),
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
		run.Status.Objects["flags-a"].EncodedBytes)
	assert.Zero(t, run.Status.Objects["flags-b"].EncodedBytes)

	var none *flagruntime.FlagSet

	assert.False(t, none.EncodedValue("a", "A").Held(), "no flag set holds nothing")
}
