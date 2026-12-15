package corehttp_test

import (
	jsonv2 "encoding/json/v2"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

// reasonFlagsYAML has one flag for each way that an answer is given.
const reasonFlagsYAML = `
disabled:
  disable: true
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
static-fixed:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
static-pct:
  variations: {a: a, b: b}
  defaultRule: {name: default, percentage: {a: 50, b: 50}}
rule-fixed:
  variations: {on: true, off: false}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: on}
  defaultRule: {name: default, variation: off}
rule-pct:
  variations: {a: a, b: b}
  targeting:
    - {name: vip, query: 'tier eq "vip"', percentage: {a: 50, b: 50}}
  defaultRule: {name: default, variation: b}
default-fixed:
  variations: {on: true, off: false}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: on}
  defaultRule: {name: default, variation: off}
default-pct:
  variations: {a: a, b: b}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: a}
  defaultRule: {name: default, percentage: {a: 50, b: 50}}
default-pct-full:
  variations: {a: a, b: b}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: a}
  defaultRule: {name: default, percentage: {a: 0, b: 100}}
default-unnamed:
  variations: {on: true, off: false}
  targeting:
    - {query: 'tier eq "vip"', variation: on}
  defaultRule: {variation: off}
progressive-only:
  variations: {a: a, b: b}
  defaultRule:
    name: default
    progressiveRollout:
      initial: {variation: a, date: 2025-06-14T00:00:00Z}
      end: {variation: b, date: 2025-06-16T00:00:00Z}
progressive-rules:
  variations: {a: a, b: b}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: a}
  defaultRule:
    name: default
    progressiveRollout:
      initial: {variation: a, date: 2025-06-14T00:00:00Z}
      end: {variation: b, date: 2025-06-16T00:00:00Z}
scheduled:
  variations: {old: old, new: new}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: old}
  defaultRule: {name: default, variation: old}
  scheduledRollout:
    - date: 2025-06-01T00:00:00Z
      defaultRule: {name: default, percentage: {old: 50, new: 50}}
    - date: 2030-01-01T00:00:00Z
      defaultRule: {name: default, variation: new}
experiment:
  variations: {a: a, b: b}
  experimentation:
    start: 2025-06-01T00:00:00Z
    end: 2025-07-01T00:00:00Z
  defaultRule: {name: default, percentage: {a: 50, b: 50}}
segment-unknown:
  variations: {on: true, off: false}
  targeting:
    - {name: audience, query: 'targetingKey in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
`

// The reasons the table checks, the variations of its flags and its dates.
const (
	reasonStatic         = "STATIC"
	reasonTargetMatch    = "TARGETING_MATCH"
	reasonSplit          = "SPLIT"
	reasonDisabled       = "DISABLED"
	reasonGOFFDefault    = "DEFAULT"
	reasonGOFFMatchSplit = "TARGETING_MATCH_SPLIT"
	variantOn            = "on"
	variantOff           = "off"
	reasonMidDate        = "2025-06-15T12:00:00Z"
	reasonOther          = "other"
	reasonDefaultKey     = "semaphore_defaultRule"
)

func reasonContexts() []metaContext {
	return []metaContext{
		{name: tierVIP, key: tierVIP, tier: tierVIP, date: reasonMidDate},
		{name: reasonOther, key: "u2", tier: statesOtherTier, date: reasonMidDate},
		{name: "other-late", key: "u2", tier: statesOtherTier, date: "2031-01-01T00:00:00Z"},
	}
}

// answerLine is the answer of an OFREP or a GO Feature Flag endpoint reduced to what the table shows.
type answerLine struct {
	Metadata  map[string]any `json:"metadata"`
	Reason    string         `json:"reason"`
	Variant   string         `json:"variant"`
	Variation string         `json:"variationType"`
	ErrorCode string         `json:"errorCode"`
}

func (a *answerLine) String() string {
	variant := a.Variant
	if variant == "" {
		variant = a.Variation
	}

	keys := make([]string, 0, len(a.Metadata))
	for key := range a.Metadata {
		keys = append(keys, key)
	}

	slices.Sort(keys)

	meta := make([]string, 0, len(keys))
	for _, key := range keys {
		meta = append(meta, fmt.Sprintf("%s=%v", key, a.Metadata[key]))
	}

	return fmt.Sprintf("%-16s %-6s [%s] %s", a.Reason, variant, strings.Join(meta, " "), a.ErrorCode)
}

func decodeAnswer(t *testing.T, body []byte) *answerLine {
	t.Helper()

	var line answerLine

	require.NoError(t, jsonv2.Unmarshal(body, &line, jsonkit.Lenient()), string(body))

	return &line
}

// reasonBulk are the entries of a bulk answer.
type reasonBulk struct {
	Flags []struct {
		answerLine

		Key string `json:"key"`
	} `json:"flags"`
}

func reasonRig(t *testing.T) *endpoints {
	t.Helper()

	rig := newV2With(t, &v2Options{connections: deadConnection(t), cold: true, flags: reasonFlagsYAML})
	rig.segments = map[string][]byte{segObjectName: []byte(segDocMissing)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	return newEndpoints(corehttp.NewAdapter(rig.source))
}

// The reason of every answer for every kind of flag, on the four routes: OFREP single and bulk, and the two routes that
// follow GO Feature Flag (the evaluation of a flag and all the flags). The file was recorded on main before the change:
// the diff of the file is the change of the reasons of the OFREP routes.
func TestReasonTable_AllRoutes(t *testing.T) {
	t.Parallel()

	ends := reasonRig(t)

	flags := append(flagNames(reasonFlagsYAML), "missing-flag")

	var out strings.Builder

	for _, current := range reasonContexts() {
		var bulk reasonBulk

		rec := httptest.NewRecorder()
		ends.bulk.ServeHTTP(rec, postBody(t, pathOFREPBulk, current.ofrep()))
		require.NoError(t, jsonv2.Unmarshal(rec.Body.Bytes(), &bulk, jsonkit.Lenient()))

		var all struct {
			Flags map[string]*answerLine `json:"flags"`
		}

		rec = httptest.NewRecorder()
		require.NoError(t, ends.all.Handler(rec, postBody(t, pathAllFlags, current.v1())))
		require.NoError(t, jsonv2.Unmarshal(rec.Body.Bytes(), &all, jsonkit.Lenient()))

		for _, flag := range flags {
			req := postBody(t, pathOFREPOne+flag, current.ofrep())
			req.SetPathValue("flagKey", flag)

			rec = httptest.NewRecorder()
			require.NoError(t, ends.one.Evaluate(rec, req))

			fmt.Fprintf(&out, "== %s / %s\n  ofrep  %d %s\n", current.name, flag, rec.Code,
				decodeAnswer(t, rec.Body.Bytes()))

			for i := range bulk.Flags {
				if bulk.Flags[i].Key == flag {
					fmt.Fprintf(&out, "  bulk   %s\n", &bulk.Flags[i].answerLine)
				}
			}

			req = postBody(t, fmt.Sprintf(pathEval, flag), current.v1())
			req.SetPathValue("flagKey", flag)

			rec = httptest.NewRecorder()
			require.NoError(t, ends.eval.Handler(rec, req))
			fmt.Fprintf(&out, "  v1eval %d %s\n", rec.Code, decodeAnswer(t, rec.Body.Bytes()))

			if line, ok := all.Flags[flag]; ok {
				fmt.Fprintf(&out, "  v1all  %s\n", line)
			}
		}
	}

	fixture.Assert(t, fixturesFS, "parity/reason_table.txt", out.String())
}

// reasonRow is what each route answers for a flag and a context.
type reasonRow struct {
	name, flag, context string
	// wantOFREP is the reason of the OFREP routes, and wantVariant its variation
	wantOFREP, wantVariant string
	// wantGOFF is the reason of the evaluation route that follows GO Feature Flag
	wantGOFF string
	// wantDefaultRule is whether the metadata of the OFREP answers says that the default rule answered
	wantDefaultRule bool
}

func reasonRows() []reasonRow {
	return []reasonRow{
		{
			name: "disabled", flag: "disabled", context: reasonOther,
			wantOFREP: reasonDisabled, wantVariant: "SdkDefault", wantGOFF: reasonDisabled,
		},
		{
			name: "no rules, fixed default", flag: "static-fixed", context: reasonOther,
			wantOFREP: reasonStatic, wantVariant: variantOn, wantGOFF: reasonStatic,
		},
		{
			name: "no rules, percentage default", flag: "static-pct", context: reasonOther,
			wantOFREP: reasonSplit, wantVariant: "b", wantGOFF: reasonSplit,
		},
		{
			name: "rule matched, fixed", flag: "rule-fixed", context: tierVIP,
			wantOFREP: reasonTargetMatch, wantVariant: variantOn, wantGOFF: reasonTargetMatch,
		},
		{
			name: "rule matched, percentage", flag: "rule-pct", context: tierVIP,
			wantOFREP: reasonSplit, wantVariant: "b", wantGOFF: reasonGOFFMatchSplit,
		},
		{
			name: "rules, none matched, fixed default", flag: "default-fixed", context: reasonOther,
			wantOFREP: reasonTargetMatch, wantVariant: variantOff, wantGOFF: reasonGOFFDefault, wantDefaultRule: true,
		},
		{
			name: "rules, none matched, unnamed default", flag: "default-unnamed", context: reasonOther,
			wantOFREP: reasonTargetMatch, wantVariant: variantOff, wantGOFF: reasonGOFFDefault, wantDefaultRule: true,
		},
		{
			name: "rules, none matched, full share default", flag: "default-pct-full", context: reasonOther,
			wantOFREP: reasonTargetMatch, wantVariant: "b", wantGOFF: reasonGOFFDefault, wantDefaultRule: true,
		},
		{
			name: "rules, none matched, percentage default", flag: "default-pct", context: reasonOther,
			wantOFREP: reasonSplit, wantVariant: "a", wantGOFF: reasonSplit,
		},
		{
			name: "progressive rollout default", flag: "progressive-rules", context: reasonOther,
			wantOFREP: reasonSplit, wantVariant: "b", wantGOFF: reasonSplit,
		},
		{
			name: "unknown segment skips the rule", flag: "segment-unknown", context: reasonOther,
			wantOFREP: reasonTargetMatch, wantVariant: variantOff, wantGOFF: reasonGOFFDefault, wantDefaultRule: true,
		},
	}
}

// The reason of an answer on the OFREP routes (single and bulk) and on the route that follows GO Feature Flag: the
// default rule of a flag with rules is TARGETING_MATCH with the key semaphore_defaultRule on OFREP, and DEFAULT, with
// no such key, on the other; every reason on OFREP is in the closed enum of the protocol.
func TestReasonTable_Rows(t *testing.T) {
	t.Parallel()

	ends := reasonRig(t)
	contexts := map[string]metaContext{}

	for _, current := range reasonContexts() {
		contexts[current.name] = current
	}

	enum := []string{reasonStatic, reasonTargetMatch, reasonSplit, reasonDisabled, "UNKNOWN"}

	for _, tt := range reasonRows() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			current := contexts[tt.context]

			req := postBody(t, pathOFREPOne+tt.flag, current.ofrep())
			req.SetPathValue("flagKey", tt.flag)

			rec := httptest.NewRecorder()
			require.NoError(t, ends.one.Evaluate(rec, req))

			single := decodeAnswer(t, rec.Body.Bytes())
			assert.Contains(t, enum, single.Reason)
			assert.Equal(t, tt.wantOFREP, single.Reason)
			assert.Equal(t, tt.wantVariant, single.Variant)
			assert.Equal(t, tt.wantDefaultRule, hasKey(single.Metadata, reasonDefaultKey))

			var bulk reasonBulk

			rec = httptest.NewRecorder()
			ends.bulk.ServeHTTP(rec, postBody(t, pathOFREPBulk, current.ofrep()))
			require.NoError(t, jsonv2.Unmarshal(rec.Body.Bytes(), &bulk, jsonkit.Lenient()))

			var item *answerLine

			for i := range bulk.Flags {
				if bulk.Flags[i].Key == tt.flag {
					item = &bulk.Flags[i].answerLine
				}
			}

			require.NotNil(t, item)
			assert.Equal(t, tt.wantOFREP, item.Reason)
			assert.Equal(t, tt.wantDefaultRule, hasKey(item.Metadata, reasonDefaultKey))

			req = postBody(t, fmt.Sprintf(pathEval, tt.flag), current.v1())
			req.SetPathValue("flagKey", tt.flag)

			rec = httptest.NewRecorder()
			require.NoError(t, ends.eval.Handler(rec, req))

			goff := decodeAnswer(t, rec.Body.Bytes())
			assert.Equal(t, tt.wantGOFF, goff.Reason)
			assert.False(t, hasKey(goff.Metadata, reasonDefaultKey))
		})
	}
}

func hasKey(metadata map[string]any, key string) bool {
	_, found := metadata[key]

	return found
}
