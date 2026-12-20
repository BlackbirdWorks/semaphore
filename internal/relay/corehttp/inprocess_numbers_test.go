package corehttp_test

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	numbersFlagsObject = "flags-numbers"

	// The numbers of the check of a 32-bit evaluator, as a variation of each value type and as a literal of a query.
	numbersFlagsYAML = `
int-max31m1:
  variations: {big: 2147483647, small: 1}
  defaultRule: {name: default, variation: big}
int-min31:
  variations: {big: -2147483648, small: 1}
  defaultRule: {name: default, variation: big}
int-min31m1:
  variations: {big: -2147483649, small: 1}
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
float-1e10:
  variations: {big: 1.5e10, small: 1.5}
  defaultRule: {name: default, variation: big}
float-1e10-zero:
  variations: {big: 15000000000.0, small: 1.5}
  defaultRule: {name: default, variation: big}
float-1e10-exp:
  variations: {big: 1e10, small: 1.5}
  defaultRule: {name: default, variation: big}
float-p31:
  variations: {big: 2147483648.5, small: 1.5}
  defaultRule: {name: default, variation: big}
float-p51:
  variations: {big: 2251799813685248.5, small: 1.5}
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
experiment-pending:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
  experimentation:
    start: 2900-01-01T00:00:00Z
    end: 2999-01-01T00:00:00Z
`
)

// The configuration route sends the numbers a 32-bit evaluator reads like the relay with the digits the remote path
// answers (exact up to 64 bits), and refuses the flag that holds an integer outside the 32-bit range (a variation, or a
// literal of a query): a float with a fraction and a number inside the range are served. An experimentation window is
// served as it is. The measurement of what a 32-bit evaluator makes of the numbers is in
// openfeature/provider_tests/go-integration-tests (TestCompat).
//
// The route copies the window as written and evaluates nothing, so no row reads a clock; the dates of the three windows
// (running, ended, pending) are centuries away from now on both sides anyway.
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
		flag, wantQuery string
		// wantRefusal is the end of the reason of a flag that is refused: the number that makes it unsafe
		wantRefusal string
		// wantBig is the exact text of the number of the variation "big" and whether it is an integer token
		wantBig                        string
		wantWindowStart, wantWindowEnd string
		wantBigInteger                 bool
	}{
		{flag: "int-max31m1", wantBig: "2147483647", wantBigInteger: true},
		{flag: "int-min31", wantBig: "-2147483648", wantBigInteger: true},
		{flag: "int-min31m1", wantRefusal: `variation \"big\" is -2147483649`},
		{flag: "int-p31", wantRefusal: `variation \"big\" is 2147483648`},
		{flag: "int-p32p1", wantRefusal: `variation \"big\" is 4294967297`},
		{flag: "int-p53", wantRefusal: `variation \"big\" is 9007199254740992`},
		{flag: "float-1e10", wantRefusal: `variation \"big\" is 15000000000`},
		{flag: "float-1e10-zero", wantRefusal: `variation \"big\" is 15000000000`},
		{flag: "float-1e10-exp", wantRefusal: `variation \"big\" is 10000000000`},
		{flag: "float-p31", wantBig: "2147483648.5"},
		{flag: "float-p51", wantBig: "2251799813685248.5"},
		{flag: "literal-max31m1", wantQuery: "n gt 2147483647"},
		{flag: "literal-p32p1", wantRefusal: "rule 0 holds the number 4294967297"},
		{flag: "literal-p53", wantRefusal: "rule 0 holds the number 9007199254740992"},
		{
			flag: "experiment-running", wantWindowStart: "2000-01-01T00:00:00Z", wantWindowEnd: "2100-01-01T00:00:00Z",
		},
		{flag: "experiment-ended", wantWindowStart: "2000-01-01T00:00:00Z", wantWindowEnd: "2001-01-01T00:00:00Z"},
		{
			flag: "experiment-pending", wantWindowStart: "2900-01-01T00:00:00Z", wantWindowEnd: "2999-01-01T00:00:00Z",
		},
	}

	for _, tt := range tests {
		t.Run(tt.flag, func(t *testing.T) {
			t.Parallel()

			raw, found := got.Flags[tt.flag]
			require.True(t, found, "the flag is in the answer")

			if tt.wantRefusal != "" {
				assert.Contains(t, string(raw), `"disable":true`)
				assert.Contains(
					t,
					string(raw),
					`"semaphore_in_process_refused":"`+flagdef.WideNumberRefusalPrefix+tt.wantRefusal+`"`,
				)
				assert.NotContains(t, string(raw), `"targeting"`)

				return
			}

			assert.NotContains(t, string(raw), `"disable"`)
			assert.NotContains(t, string(raw), `semaphore_in_process_refused`)

			// numbers stay the raw text of the answer, so a digit or a fraction that changed is seen
			var flag struct {
				Variations      map[string]jsontext.Value `json:"variations"`
				Experimentation *struct {
					Start string `json:"start"`
					End   string `json:"end"`
				} `json:"experimentation"`
				Targeting []struct {
					Query string `json:"query"`
				} `json:"targeting"`
			}

			require.NoError(t, jsonv2.Unmarshal(raw, &flag, jsonkit.Lenient()))

			if tt.wantBig != "" {
				big := flag.Variations["big"]
				require.Equal(t, jsontext.Kind('0'), big.Kind(), "the variation big is a number: %s", big)
				assert.Equal(t, tt.wantBig, string(big))
				assert.Equal(t, tt.wantBigInteger, !strings.ContainsAny(string(big), ".eE"), "integer token")
			}

			if tt.wantQuery != "" {
				require.Len(t, flag.Targeting, 1)
				assert.Equal(t, tt.wantQuery, flag.Targeting[0].Query)
			}

			if tt.wantWindowStart != "" {
				require.NotNil(t, flag.Experimentation)
				assert.Equal(t, tt.wantWindowStart, flag.Experimentation.Start)
				assert.Equal(t, tt.wantWindowEnd, flag.Experimentation.End)
			}
		})
	}
}

// A flag that starts to hold an integer outside the 32-bit range is refused after the reload and changes the tag, and a
// flag that stops gives the first answer and tag back; a client that holds the tag of the plain flag is not told
// "not modified".
func TestE2E_FlagConfigurationInProcessWideNumberReload(t *testing.T) {
	t.Parallel()

	const (
		narrow = "gate:\n  variations: {big: 2147483647, small: 1}\n  defaultRule: {name: default, variation: big}\n"
		wide   = "gate:\n  variations: {big: 2147483648, small: 1}\n  defaultRule: {name: default, variation: big}\n"
	)

	rig := newV2With(t, &v2Options{connections: deadConnection(t), cold: true})
	rig.flags[numbersFlagsObject] = []byte(narrow)
	rig.sets = []flagspec.FlagSet{{Name: setName, Sources: []string{numbersFlagsObject}, APIKeys: []string{tenantKey}}}

	rig.publish(t)
	rig.poll(t)

	first, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, `{}`, tenantKey, "")
	require.Equal(t, http.StatusOK, first.status)
	assert.NotContains(t, first.body, "semaphore_in_process_refused")

	rig.flags[numbersFlagsObject] = []byte(wide)
	rig.publish(t)
	rig.poll(t)

	second, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, `{}`, tenantKey, first.tag)
	assert.Equal(t, http.StatusOK, second.status, "the tag of the narrow flag does not revalidate the refused one")
	assert.NotEqual(t, first.tag, second.tag)
	assert.Contains(
		t,
		second.body,
		`"semaphore_in_process_refused":"`+flagdef.WideNumberRefusalPrefix+`variation \"big\" is 2147483648"`,
	)

	rig.flags[numbersFlagsObject] = []byte(narrow)
	rig.publish(t)
	rig.poll(t)

	third, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, `{}`, tenantKey, "")
	assert.Equal(t, first.tag, third.tag)
	assert.NotContains(t, third.body, "semaphore_in_process_refused")
}
