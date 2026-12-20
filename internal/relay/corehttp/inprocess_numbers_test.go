package corehttp_test

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	numbersFlagsObject = "flags-numbers"

	// The numbers of the check of a 32-bit evaluator, as a variation of each value type and as a literal of a query.
	numbersFlagsYAML = `
int-max31m1:
  variations: {big: 2147483647, small: 1}
  defaultRule: {name: default, variation: big}
int-p31:
  variations: {big: 2147483648, small: 1}
  defaultRule: {name: default, variation: big}
int-p32p1:
  variations: {big: 4294967297, small: 1}
  defaultRule: {name: default, variation: big}
int-p53:
  variations: {big: 9007199254740992, small: 1}
  defaultRule: {name: default, variation: big}
float-p31:
  variations: {big: 2147483648.5, small: 1.5}
  defaultRule: {name: default, variation: big}
float-p53:
  variations: {big: 9007199254740992.5, small: 1.5}
  defaultRule: {name: default, variation: big}
literal-max31m1:
  variations: {hit: true, miss: false}
  targeting:
    - {name: over, query: 'n gt 2147483647', variation: hit}
  defaultRule: {name: default, variation: miss}
literal-p32p1:
  variations: {hit: true, miss: false}
  targeting:
    - {name: over, query: 'n gt 4294967297', variation: hit}
  defaultRule: {name: default, variation: miss}
literal-p53:
  variations: {hit: true, miss: false}
  targeting:
    - {name: over, query: 'n gt 9007199254740992', variation: hit}
  defaultRule: {name: default, variation: miss}
experiment-running:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
  experimentation:
    start: 2000-01-01T00:00:00Z
    end: 2100-01-01T00:00:00Z
experiment-ended:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
  experimentation:
    start: 2000-01-01T00:00:00Z
    end: 2001-01-01T00:00:00Z
`
)

// The configuration route sends numbers with the digits the remote path answers (exact up to 64 bits) and an
// experimentation window as it is: the in-process evaluator of GO Feature Flag reads both, so neither flag is refused.
// What a 32-bit evaluator makes of the numbers is measured against the real provider in
// openfeature/provider_tests/go-integration-tests (TestCompat_InProcessAgreesWithRemote).
func TestE2E_FlagConfigurationInProcessNumbersAndExperimentation(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{connections: deadConnection(t), cold: true})
	rig.flags[numbersFlagsObject] = []byte(numbersFlagsYAML)
	rig.sets = []flagspec.FlagSet{{Name: setName, Sources: []string{numbersFlagsObject}, APIKeys: []string{tenantKey}}}

	rig.publish(t)
	rig.poll(t)

	code, _, body := do(t, http.MethodPost, rig.url+pathConfig, `{}`, keyHeader(tenantKey))
	require.Equal(t, http.StatusOK, code, string(body))

	var got struct {
		Flags map[string]jsontext.Value `json:"flags"`
	}

	require.NoError(t, jsonv2.Unmarshal(body, &got, jsonkit.Lenient()))

	tests := []struct {
		flag          string
		wantFragments []string
	}{
		{flag: "int-max31m1", wantFragments: []string{`"big":2147483647`}},
		{flag: "int-p31", wantFragments: []string{`"big":2147483648`}},
		{flag: "int-p32p1", wantFragments: []string{`"big":4294967297`}},
		{flag: "int-p53", wantFragments: []string{`"big":9007199254740992`}},
		{flag: "float-p31", wantFragments: []string{`"big":2147483648.5`}},
		{flag: "float-p53", wantFragments: []string{`"big":9007199254740992`}},
		{flag: "literal-max31m1", wantFragments: []string{`"query":"n gt 2147483647"`}},
		{flag: "literal-p32p1", wantFragments: []string{`"query":"n gt 4294967297"`}},
		{flag: "literal-p53", wantFragments: []string{`"query":"n gt 9007199254740992"`}},
		{flag: "experiment-running", wantFragments: []string{
			`"experimentation":{`, `"start":"2000-01-01T00:00:00Z"`, `"end":"2100-01-01T00:00:00Z"`,
		}},
		{flag: "experiment-ended", wantFragments: []string{
			`"experimentation":{`, `"start":"2000-01-01T00:00:00Z"`, `"end":"2001-01-01T00:00:00Z"`,
		}},
	}

	for _, tt := range tests {
		t.Run(tt.flag, func(t *testing.T) {
			t.Parallel()

			raw, found := got.Flags[tt.flag]
			require.True(t, found, "the flag is in the answer")

			assert.NotContains(t, string(raw), `"disable"`)
			assert.NotContains(t, string(raw), `semaphore_in_process_refused`)

			for _, fragment := range tt.wantFragments {
				assert.Contains(t, string(raw), fragment)
			}
		})
	}
}
