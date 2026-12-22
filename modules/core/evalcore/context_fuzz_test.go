package evalcore_test

import (
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// FuzzContextFromRequest holds the evaluation context that the OFREP and the v1 handlers build from a request body (the
// map of the request is adopted) to: no panic in what reads it; the readers (ExtractProtectedFields, IsAnonymous,
// ToMap) do not change the map; ToMap is a copy at the top level and carries the targeting key of the context; a whole
// number of the request is an int of the same value and any other number stays as it was; the legacy reserved key is
// reported as used exactly when it is in the request, and a current date time that reads is the one of the request.
func FuzzContextFromRequest(f *testing.F) {
	for _, seed := range []string{
		`{}`,
		`{"targetingKey":"u1","plan":"pro","n":3,"x":2.5,"big":1e300,"neg":-9223372036854775808}`,
		`{"targetingKey":5,"semaphore":{"currentDateTime":"2024-01-02T03:04:05Z","flagList":["a",1,null,"b"]}}`,
		`{"gofeatureflag":{"flagList":["x"]},"semaphore":{"flagList":[]}}`,
		`{"gofeatureflag":"x","semaphore":null,"anonymous":true}`,
		`{"semaphore":{"currentDateTime":"not a date","exporterMetadata":{"a":{"b":[1]}}}}`,
		`{"targetingKey":"","semaphore":{"flagList":"all"},"nested":{"a":[1,2,{"b":3.0}]}}`,
		`{"n":9223372036854775808,"m":1.0,"k":-0.0}`,
	} {
		f.Add([]byte(seed))
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 1<<16 {
			t.Skip()
		}

		var request map[string]any
		if jsonkit.Unmarshal(data, &request) != nil || request == nil {
			t.Skip()
		}

		//nolint:errcheck // optional type assertion in test fake or helper
		key, _ := request["targetingKey"].(string)
		original := maps.Clone(request)

		built := evalcore.ConvertEvaluationCtxFromRequest(key, request)

		checkNumbers(t, original, built.GetCustom())
		checkReaders(t, key, request, &built)
	})
}

// checkNumbers holds the attributes of the built context to the request: a whole number is an int of the same value,
// any other attribute is as it was, and no attribute is added.
func checkNumbers(t *testing.T, original, built map[string]any) {
	t.Helper()

	assert.Len(t, built, len(original), "the context holds attributes that the request did not carry")

	for name, was := range original {
		now, ok := built[name]
		require.True(t, ok, "attribute %q was lost", name)

		if number, isFloat := was.(float64); isFloat && evalcore.IsIntegral(number) {
			whole, isInt := now.(int)
			require.True(t, isInt, "whole number %v of %q is %T", was, name, now)
			assert.InDelta(t, number, float64(whole), 0, "whole number of %q changed its value", name)

			continue
		}

		assert.Equal(t, was, now, "attribute %q changed", name)
	}
}

// checkReaders holds what reads the context: no change of the attributes, a copy that carries the targeting key, the
// legacy key reported as it is in the request, the date of the reserved attribute as it reads.
func checkReaders(t *testing.T, key string, request map[string]any, built *ffcontext.EvaluationContext) {
	t.Helper()

	before, err := jsonkit.Marshal(built.GetCustom())
	require.NoError(t, err)

	var protected ffcontext.ContextSpecifics

	require.NotPanics(t, func() {
		protected = built.ExtractProtectedFields()
		_ = built.IsAnonymous()
	})

	copied := built.ToMap()
	assert.Equal(t, key, copied["targetingKey"], "the copy does not carry the targeting key of the context")

	added := "added-by-the-test"
	for _, present := copied[added]; present; _, present = copied[added] {
		added += "_"
	}

	copied[added] = true

	after, err := jsonkit.Marshal(built.GetCustom())
	require.NoError(t, err)
	assert.JSONEq(t, string(before), string(after), "a reader changed the attributes of the context")
	assert.NotContains(t, built.GetCustom(), added, "ToMap is not a copy")

	_, legacy := request[ffcontext.LegacyReservedKey]
	assert.Equal(t, legacy, protected.UsedLegacyKey, "the legacy reserved key is reported wrong")

	//nolint:errcheck // optional type assertion in test fake or helper
	reserved, _ := request[ffcontext.ReservedKey].(map[string]any)
	//nolint:errcheck // optional type assertion in test fake or helper
	text, _ := reserved["currentDateTime"].(string)

	want, parseErr := time.Parse(time.RFC3339, text)
	if parseErr == nil {
		require.NotNil(t, protected.CurrentDateTime)
		assert.True(t, want.Equal(*protected.CurrentDateTime), "current date time %q is read as %v", text,
			protected.CurrentDateTime)
	}
}
