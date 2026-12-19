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
	stringFlagKey     = "string-flag"
	compatFlagsObject = "flags-compat"
	compatSegObject   = "people-compat"
	compatFlagsYAML   = `
bool-flag:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
string-flag:
  variations: {a: alpha, b: beta}
  defaultRule: {name: default, variation: a}
number-flag:
  variations: {int: 42, float: 1.5}
  defaultRule: {name: default, variation: int}
object-flag:
  variations: {cfg: {name: semaphore, retries: 3}, other: {name: other, retries: 1}}
  defaultRule: {name: default, variation: cfg}
query-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: on}
  defaultRule: {name: default, variation: off}
percentage-flag:
  variations: {on: true, off: false}
  defaultRule:
    name: default
    percentage: {on: 30, off: 70}
progressive-flag:
  variations: {a: A, b: B}
  defaultRule:
    name: default
    progressiveRollout:
      initial: {variation: a, date: 2030-01-01T05:00:00Z}
      end: {variation: b, date: 2030-01-05T05:00:00Z}
scheduled-flag:
  variations: {a: A, b: B}
  defaultRule: {name: default, variation: a}
  scheduledRollout:
    - date: 2030-04-10T00:00:00Z
      defaultRule: {name: default, variation: b}
large-number-flag:
  variations: {big: 9007199254740993, small: 1}
  defaultRule: {name: default, variation: big}
static-segment-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("beta")', variation: on}
  defaultRule: {name: default, variation: off}
lookup-segment-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
unresolved-segment-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("nobody-defined-this")', variation: on}
  defaultRule: {name: default, variation: off}
`
	compatSegmentsYAML = segHeaderYAML + "  - name: beta\n    members: [alice]\n" +
		"  - name: audience\n    connection: audiences\n    mode: lookup\n"
)

// servedFlag is the part of a flag of the configuration answer that an in-process provider reads to decide.
type servedFlag struct {
	Metadata map[string]any `json:"metadata"`
	Disable  bool           `json:"disable"`
}

// POST /v1/flag/configuration is read by the in-process providers of GO Feature Flag, which evaluate the flags
// themselves with the evaluator of GO Feature Flag. A flag that evaluator answers like the relay is served unchanged. A
// flag it would answer differently (it has no segment function: a rule that names a segment never matches there, so a
// member would silently get the default) is served disabled with the reason, and the other flags are not touched.
func TestE2E_FlagConfigurationInProcessCompatibility(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{connections: deadConnection(t), cold: true})
	rig.flags[compatFlagsObject] = []byte(compatFlagsYAML)
	rig.segments = map[string][]byte{compatSegObject: []byte(compatSegmentsYAML)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{compatFlagsObject}, SegmentSources: []string{compatSegObject},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	code, _, body := do(t, http.MethodPost, rig.url+pathConfig, `{}`, keyHeader(tenantKey))
	require.Equal(t, http.StatusOK, code, string(body))

	var got struct {
		Flags map[string]jsontext.Value `json:"flags"`
	}

	require.NoError(t, jsonv2.Unmarshal(body, &got, jsonkit.Lenient()))

	const (
		reasonKey = "semaphore_in_process_refused"
		needs     = " and needs remote evaluation"
	)

	tests := []struct {
		flag          string
		wantReason    string
		wantFragments []string
	}{
		{flag: "bool-flag", wantFragments: []string{
			`"variations":{"off":false,"on":true}`, `"defaultRule":{"name":"default","variation":"on"}`,
		}},
		{flag: stringFlagKey, wantFragments: []string{`"a":"alpha"`, `"b":"beta"`}},
		{flag: "number-flag", wantFragments: []string{`"float":1.5`, `"int":42`}},
		{flag: "object-flag", wantFragments: []string{`"cfg":{"name":"semaphore","retries":3}`}},
		{flag: "query-flag", wantFragments: []string{
			`"targeting":[{"name":"vip","query":"tier eq \"vip\"","variation":"on"}]`,
		}},
		{flag: "percentage-flag", wantFragments: []string{`"percentage":{"off":70,"on":30}`}},
		{flag: "progressive-flag", wantFragments: []string{
			`"progressiveRollout":{`, `"date":"2030-01-05T05:00:00Z"`,
		}},
		{flag: "scheduled-flag", wantFragments: []string{
			`"scheduledRollout":[{`, `"date":"2030-04-10T00:00:00Z"`,
		}},
		{flag: "large-number-flag", wantFragments: []string{`"big":9007199254740993`}},
		{flag: "static-segment-flag", wantReason: "the flag uses segments (beta)" + needs},
		{flag: "lookup-segment-flag", wantReason: "the flag uses segments (audience)" + needs},
		{flag: "unresolved-segment-flag", wantReason: "the flag uses segments (nobody-defined-this)" + needs},
	}

	for _, tt := range tests {
		t.Run(tt.flag, func(t *testing.T) {
			t.Parallel()

			raw, found := got.Flags[tt.flag]
			require.True(t, found, "the flag is in the answer, refused or not")

			var served servedFlag

			require.NoError(t, jsonv2.Unmarshal(raw, &served, jsonkit.Lenient()))

			if tt.wantReason == "" {
				assert.False(t, served.Disable)
				assert.NotContains(t, served.Metadata, reasonKey)

				for _, fragment := range tt.wantFragments {
					assert.Contains(t, string(raw), fragment)
				}

				return
			}

			assert.True(t, served.Disable)
			assert.Equal(t, tt.wantReason, served.Metadata[reasonKey])
			assert.NotContains(t, string(raw), `"targeting"`, "the rule that names the segment is not handed out")
			assert.Contains(t, string(raw), `"requiresServerEvaluation"`)
		})
	}
}
