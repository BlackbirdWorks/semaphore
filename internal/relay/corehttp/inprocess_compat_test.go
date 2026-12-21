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
	// betaStaticUse is how a flag that uses only the static segment beta shows it on the configuration route.
	betaStaticUse     = `"segments":["beta"],"requiresServerEvaluation":false`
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
snapshot-segment-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("audience-snap")', variation: on}
  defaultRule: {name: default, variation: off}
disabled-rule-segment-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("beta")', variation: on, disable: true}
  defaultRule: {name: default, variation: off}
`
	compatSegmentsYAML = segHeaderYAML + "  - name: beta\n    members: [alice]\n" +
		"  - name: audience\n    connection: audiences\n    mode: lookup\n" +
		"  - name: audience-snap\n    connection: audiences\n    mode: snapshot\n"
)

// snapshotNotLoadedRefusal is the reason of a flag that names a snapshot segment whose store was never reached: the
// relay holds no members, so nothing is written into the rules.
const snapshotNotLoadedRefusal = flagdef.InlineRefusalPrefix +
	"rewriting the rule: a segment cannot be written into the rules: the segment is not loaded yet; " +
	"evaluate it on the relay"

// POST /v1/flag/configuration is read by the in-process providers of GO Feature Flag, which evaluate the flags
// themselves with the evaluator of GO Feature Flag. A flag that evaluator answers like the relay is served unchanged.
// A flag whose rules name a segment is served disabled, without rules, with the reason in its metadata, and keeps
// `segments` and `requiresServerEvaluation` (fields no provider reads) that say why: the evaluator has no segment
// function, so a member would get the default there. A flag that names a segment only in a disabled rule is refused
// too (row disabled-rule-segment-flag): the evaluator parses the query before it looks at the disable switch, and a
// scheduled step can enable the rule again.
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

	tests := []struct {
		flag          string
		wantReason    string
		wantFragments []string
		wantRefused   bool
		// ruleDisabled is a flag that is served as it is and holds a rule that is disabled.
		ruleDisabled bool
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
		{
			flag: "large-number-flag", wantRefused: true,
			wantReason: flagdef.WideNumberRefusalPrefix + whereBigVariation,
		},
		{flag: "static-segment-flag", wantFragments: []string{
			betaStaticUse, `"query":"(targetingKey in [\"alice\"])"`,
		}},
		{
			flag: "lookup-segment-flag", wantRefused: true, wantReason: flagdef.LookupSegmentRefusal,
			wantFragments: []string{`"segments":["audience"],"requiresServerEvaluation":true`},
		},
		{flag: "snapshot-segment-flag", wantRefused: true, wantReason: snapshotNotLoadedRefusal,
			wantFragments: []string{`"segments":["audience-snap"],"requiresServerEvaluation":true`}},
		{
			flag:         "disabled-rule-segment-flag",
			ruleDisabled: true,
			wantFragments: []string{
				betaStaticUse, `"query":"(targetingKey in [\"alice\"])"`,
			},
		},
		{
			flag:        "unresolved-segment-flag",
			wantRefused: true,
			wantReason:  flagdef.SegmentRefusal,
			wantFragments: []string{
				`"segments":["nobody-defined-this"],"requiresServerEvaluation":true`,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.flag, func(t *testing.T) {
			t.Parallel()

			raw, found := got.Flags[tt.flag]
			require.True(t, found, "the flag is in the answer")

			if tt.wantRefused {
				assert.Contains(t, string(raw), `"disable":true`)
				assert.Contains(t, string(raw), `"semaphore_in_process_refused":"`+tt.wantReason+`"`)
				assert.NotContains(t, string(raw), `"targeting"`)
				assert.NotContains(t, string(raw), `segment(`)
			} else {
				assert.NotContains(t, string(raw), `semaphore_in_process_refused`)
				assert.NotContains(t, string(raw), `segment(`)

				if !tt.ruleDisabled {
					assert.NotContains(t, string(raw), `"disable"`)
				}
			}

			for _, fragment := range tt.wantFragments {
				assert.Contains(t, string(raw), fragment)
			}
		})
	}
}

// The refusal is a property of the configuration route only: the same flag evaluates over OFREP (a member of the
// segment gets the targeted value), and the log says once per load how many flags the route serves disabled.
func TestE2E_FlagConfigurationInProcessRefusalOFREP(t *testing.T) {
	t.Parallel()

	logs := &lockedBuffer{}
	rig := newV2With(t, &v2Options{
		connections: deadConnection(t), cold: true, logger: newTestLogger(logs),
	})
	rig.flags[compatFlagsObject] = []byte(compatFlagsYAML)
	rig.segments = map[string][]byte{compatSegObject: []byte(compatSegmentsYAML)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{compatFlagsObject}, SegmentSources: []string{compatSegObject},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	code, _, body := do(t, http.MethodPost, rig.url+pathOFREPOne+"static-segment-flag",
		`{"context":{"targetingKey":"alice"}}`, keyHeader(tenantKey))
	require.Equal(t, http.StatusOK, code, string(body))
	assert.Contains(t, string(body), `"value":true`)
	assert.Contains(t, string(body), `"reason":"TARGETING_MATCH"`)
	assert.NotContains(t, string(body), `semaphore_in_process_refused`)

	assert.Equal(t, 1, strings.Count(logs.all(), "served disabled to in-process providers"))
	assert.Contains(t, logs.all(), "flags_in_reloaded_flag_sets=4")
}

// The tag of the configuration answer follows the refusal: it changes when a flag starts to name a segment and when it
// stops.
func TestE2E_FlagConfigurationInProcessRefusalTag(t *testing.T) {
	t.Parallel()

	const (
		plain   = "gate:\n  variations: {on: true, off: false}\n  defaultRule: {name: default, variation: off}\n"
		refused = "gate:\n  variations: {on: true, off: false}\n  targeting:\n" +
			"    - {name: m, query: 'targetingKey in segment(\"beta\")', variation: on}\n" +
			"  defaultRule: {name: default, variation: off}\n"
	)

	rig := newV2With(t, &v2Options{connections: deadConnection(t), cold: true})
	rig.flags[compatFlagsObject] = []byte(plain)
	rig.segments = map[string][]byte{compatSegObject: []byte(compatSegmentsYAML)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{compatFlagsObject}, SegmentSources: []string{compatSegObject},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	tagOf := func() string {
		got, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, `{}`, tenantKey, "")
		require.Equal(t, http.StatusOK, got.status)
		require.NotEmpty(t, got.tag)

		return got.tag
	}

	first := tagOf()

	rig.flags[compatFlagsObject] = []byte(refused)
	rig.publish(t)
	rig.poll(t)

	second := tagOf()
	assert.NotEqual(t, first, second, "a flag that becomes refused changes the tag")

	rig.flags[compatFlagsObject] = []byte(plain)
	rig.publish(t)
	rig.poll(t)

	assert.Equal(t, first, tagOf(), "a flag that stops being refused gives the tag back")
}

// The tag changed with the served form: a client that holds the tag that a relay before the refusal gave for the same
// flags (it names the plain rule) gets the answer again, not a 304.
func TestE2E_FlagConfigurationInProcessRefusalOldTag(t *testing.T) {
	t.Parallel()

	const (
		// the tag that the same flag set had before flags that name a segment were refused
		oldTag = `"cfg-e290e8b90b1ef1e8"`
	)

	rig := newV2With(t, &v2Options{connections: deadConnection(t), cold: true})
	rig.flags[compatFlagsObject] = []byte(compatFlagsYAML)
	rig.segments = map[string][]byte{compatSegObject: []byte(compatSegmentsYAML)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{compatFlagsObject}, SegmentSources: []string{compatSegObject},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	got, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, `{}`, tenantKey, oldTag)
	assert.Equal(t, http.StatusOK, got.status)
	assert.Contains(t, got.body, "semaphore_in_process_refused")
	assert.NotEqual(t, oldTag, got.tag)

	again, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, `{}`, tenantKey, got.tag)
	assert.Equal(t, http.StatusNotModified, again.status)
}

// TestE2E_FlagConfigurationInProcessSegmentBounds checks maxInlinedSegmentSize (ids and bytes) through
// POST /v1/flag/configuration while verifying OFREP remote evaluation still serves members of every flag.
func TestE2E_FlagConfigurationInProcessSegmentBounds(t *testing.T) {
	t.Parallel()

	const (
		boundsFlagsYAML = `
within-bound-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("small")', variation: on}
  defaultRule: {name: default, variation: off}
over-ids-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("many")', variation: on}
  defaultRule: {name: default, variation: off}
over-bytes-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: members, query: 'targetingKey in segment("long")', variation: on}
  defaultRule: {name: default, variation: off}
`
		boundsSegmentsYAML = segHeaderYAML +
			"  - name: small\n    members: [alice, bob]\n" +
			"  - name: many\n    members: [a, b, c]\n" +
			"  - name: long\n    members: [abcdefghijklm]\n"
		configYAML = "server:\n  inProcessEvaluation:\n    enabled: true\n" +
			"    maxInlinedSegmentSize: {ids: 2, bytes: 12B}\n"
	)

	rig := newV2With(t, &v2Options{extra: configYAML, cold: true})
	rig.flags[compatFlagsObject] = []byte(boundsFlagsYAML)
	rig.segments = map[string][]byte{compatSegObject: []byte(boundsSegmentsYAML)}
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

	tests := []struct {
		flag          string
		member        string
		wantFragments []string
		wantRefused   bool
	}{
		{
			flag:   "within-bound-flag",
			member: "alice",
			wantFragments: []string{
				`"segments":["small"],"requiresServerEvaluation":false`,
				`"query":"(targetingKey in [\"alice\",\"bob\"])"`,
			},
		},
		{
			flag:        "over-ids-flag",
			member:      "a",
			wantRefused: true,
			wantFragments: []string{
				`"disable":true`,
				`"segments":["many"],"requiresServerEvaluation":false`,
				"semaphore_in_process_refused",
				"a segment has 3 ids, the bound is 2",
				"evaluate it on the relay",
			},
		},
		{
			flag:        "over-bytes-flag",
			member:      "abcdefghijklm",
			wantRefused: true,
			wantFragments: []string{
				`"disable":true`,
				`"segments":["long"],"requiresServerEvaluation":false`,
				"semaphore_in_process_refused",
				"a segment has 13 bytes of ids, the bound is 12",
				"evaluate it on the relay",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.flag, func(t *testing.T) {
			t.Parallel()

			raw, found := got.Flags[tt.flag]
			require.True(t, found, "the flag is in the answer")
			assertConfigBoundEntry(t, string(raw), tt.wantRefused, tt.wantFragments)

			ofrepCode, ofrepBody := ofrepValue(t, rig, tt.flag, tt.member)
			assert.Equal(t, http.StatusOK, ofrepCode, string(ofrepBody))
			assert.Contains(t, string(ofrepBody), `"value":true`)
			assert.Contains(t, string(ofrepBody), `"reason":"TARGETING_MATCH"`)
		})
	}
}

func assertConfigBoundEntry(t *testing.T, raw string, wantRefused bool, wantFragments []string) {
	t.Helper()

	if wantRefused {
		assert.NotContains(t, raw, `"targeting"`)
		assert.NotContains(t, raw, `segment(`)
	} else {
		assert.NotContains(t, raw, `semaphore_in_process_refused`)
		assert.NotContains(t, raw, `"disable"`)
		assert.NotContains(t, raw, `segment(`)
	}

	for _, fragment := range wantFragments {
		assert.Contains(t, raw, fragment)
	}
}
