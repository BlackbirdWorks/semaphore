package corehttp_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
)

// captureEnv names the directory that the test writes its fixtures to instead of checking them. The fixtures were
// captured with the test run on a checkout of the main branch before the value encodings existed: every response of
// the evaluation endpoints for the flag sets in testdata/value_fixtures, byte for byte.
const captureEnv = "SEMAPHORE_CAPTURE_FIXTURES"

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
		name string
	}{
		{name: "flags"},
		{name: "odd"},
		{name: "dup"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			yaml, err := os.ReadFile(filepath.Join("testdata", "value_fixtures", tt.name+".yaml"))
			require.NoError(t, err)

			rig := newV2With(t, &v2Options{flags: string(yaml)})
			ends := newEndpoints(corehttp.NewAdapter(rig.core))
			contexts := []evalContext{{key: "user-1", tier: tierVIP}, {key: "user-2", tier: "basic"}, {}}

			got := map[string]fixtureAnswer{}
			for name, a := range ask(t, ends, flagNames(string(yaml)), contexts) {
				got[name] = fixtureAnswer{ContentType: a.contentType, ETag: a.etag, Body: a.body, Status: a.status}
			}

			path := filepath.Join("testdata", "value_fixtures", tt.name+".responses.json")

			if dir := os.Getenv(captureEnv); dir != "" {
				raw, marshalErr := json.MarshalIndent(got, "", "  ")
				require.NoError(t, marshalErr)
				require.NoError(
					t,
					os.WriteFile(filepath.Join(dir, tt.name+".responses.json"), append(raw, '\n'), 0o600),
				)

				return
			}

			raw, err := os.ReadFile(path)
			require.NoError(t, err)

			var want map[string]fixtureAnswer
			require.NoError(t, json.Unmarshal(raw, &want))
			require.Len(t, got, len(want), "the requests of the fixtures")

			for name, expected := range want {
				assert.Equal(t, expected, got[name], name)
			}
		})
	}
}
