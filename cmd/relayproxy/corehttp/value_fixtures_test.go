package corehttp_test

import (
	"encoding/json"
	"path"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

// The fixtures were captured with the test run on a checkout of the main branch before the value encodings existed:
// every response of the evaluation endpoints for the flag sets in testdata/fixtures/values, byte for byte.

type fixtureAnswer struct {
	ContentType string `json:"contentType"`
	ETag        string `json:"etag"`
	Body        string `json:"body"`
	Status      int    `json:"status"`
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
	}{
		{name: "rich", flags: "rich.yaml", responses: "rich.responses.json"},
		{name: "odd", flags: "odd.yaml", responses: "odd.responses.json"},
		{name: "dup", flags: "dup.yaml", responses: "dup.responses.json"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			yaml := fixture.ReadString(t, fixturesFS, path.Join("values", tt.flags))

			rig := newV2With(t, &v2Options{flags: yaml, raw: true})
			ends := newEndpoints(corehttp.NewAdapter(rig.source))
			contexts := []evalContext{{key: "user-1", tier: tierVIP}, {key: "user-2", tier: "basic"}, {}}

			got := map[string]fixtureAnswer{}
			for name, a := range ask(t, ends, flagNames(yaml), contexts) {
				got[name] = fixtureAnswer{ContentType: a.contentType, ETag: a.etag, Body: a.body, Status: a.status}
			}

			raw, err := json.MarshalIndent(got, "", "  ")
			require.NoError(t, err)

			fixture.Assert(t, fixturesFS, path.Join("values", tt.responses), append(raw, '\n'))
		})
	}
}
