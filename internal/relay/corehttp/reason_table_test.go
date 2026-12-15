package corehttp_test

import (
	jsonv2 "encoding/json/v2"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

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

// reasonContext is a request context of the reason table.
type reasonContext struct{ name, key, tier, date string }

func (c reasonContext) ofrep() string {
	return metaContext{name: c.name, key: c.key, tier: c.tier, date: c.date}.ofrep()
}

func (c reasonContext) v1() string {
	return metaContext{name: c.name, key: c.key, tier: c.tier, date: c.date}.v1()
}

func reasonContexts() []reasonContext {
	return []reasonContext{
		{name: "vip", key: "vip", tier: "vip", date: "2025-06-15T12:00:00Z"},
		{name: "other", key: "u2", tier: "basic", date: "2025-06-15T12:00:00Z"},
		{name: "other-late", key: "u2", tier: "basic", date: "2031-01-01T00:00:00Z"},
	}
}

// answerLine is the answer of an OFREP or a GO Feature Flag endpoint reduced to what the table shows.
type answerLine struct {
	Reason    string         `json:"reason"`
	Variant   string         `json:"variant"`
	Variation string         `json:"variationType"`
	Metadata  map[string]any `json:"metadata"`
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

// The reason of every answer for every kind of flag, on the four routes: OFREP single and bulk, and the two routes that
// follow GO Feature Flag (the evaluation of a flag and all the flags).
func TestReasonTable_AllRoutes(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{connections: deadConnection(t), cold: true, flags: reasonFlagsYAML})
	rig.segments = map[string][]byte{segObjectName: []byte(segDocMissing)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	ends := newEndpoints(corehttp.NewAdapter(rig.source))
	flags := append(flagNames(reasonFlagsYAML), "missing-flag")

	var out strings.Builder

	for _, current := range reasonContexts() {
		var bulk struct {
			Flags []struct {
				Key string `json:"key"`
				answerLine
			} `json:"flags"`
		}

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
			err := ends.one.Evaluate(rec, req)
			require.NoError(t, err)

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
			err = ends.eval.Handler(rec, req)
			require.NoError(t, err)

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
	// wantOFREP is the reason of the OFREP routes, wantDefaultRule whether their metadata says the default rule answered
	wantOFREP        string
	wantDefaultRule  bool
	wantGOFF         string
	wantOFREPVariant string
}

func reasonRows() []reasonRow {
	return []reasonRow{
		{name: "disabled", flag: "disabled", context: "other", wantOFREP: "DISABLED", wantGOFF: "DISABLED", wantOFREPVariant: "SdkDefault"},
		{name: "no rules, fixed default", flag: "static-fixed", context: "other", wantOFREP: "STATIC", wantGOFF: "STATIC", wantOFREPVariant: "on"},
		{name: "no rules, percentage default", flag: "static-pct", context: "other", wantOFREP: "SPLIT", wantGOFF: "SPLIT", wantOFREPVariant: "b"},
		{name: "rule matched, fixed", flag: "rule-fixed", context: "vip", wantOFREP: "TARGETING_MATCH", wantGOFF: "TARGETING_MATCH", wantOFREPVariant: "on"},
		{name: "rule matched, percentage", flag: "rule-pct", context: "vip", wantOFREP: "SPLIT", wantGOFF: "TARGETING_MATCH_SPLIT", wantOFREPVariant: "b"},
		{name: "rules, none matched, fixed default", flag: "default-fixed", context: "other", wantOFREP: "TARGETING_MATCH", wantDefaultRule: true, wantGOFF: "DEFAULT", wantOFREPVariant: "off"},
		{name: "rules, none matched, unnamed default", flag: "default-unnamed", context: "other", wantOFREP: "TARGETING_MATCH", wantDefaultRule: true, wantGOFF: "DEFAULT", wantOFREPVariant: "off"},
		{name: "rules, none matched, full share default", flag: "default-pct-full", context: "other", wantOFREP: "TARGETING_MATCH", wantDefaultRule: true, wantGOFF: "DEFAULT", wantOFREPVariant: "b"},
		{name: "rules, none matched, percentage default", flag: "default-pct", context: "other", wantOFREP: "SPLIT", wantGOFF: "SPLIT", wantOFREPVariant: "a"},
		{name: "progressive rollout default", flag: "progressive-rules", context: "other", wantOFREP: "SPLIT", wantGOFF: "SPLIT", wantOFREPVariant: "b"},
		{name: "unknown segment skips the rule", flag: "segment-unknown", context: "other", wantOFREP: "TARGETING_MATCH", wantDefaultRule: true, wantGOFF: "DEFAULT", wantOFREPVariant: "off"},
	}
}

// The reason of an answer on the OFREP routes (single and bulk) and on the routes that follow GO Feature Flag: the
// default rule of a flag with rules is TARGETING_MATCH with the key semaphore_defaultRule on OFREP, DEFAULT on the
// others; every reason on OFREP is in the closed enum of the protocol.
func TestReasonTable_Rows(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{connections: deadConnection(t), cold: true, flags: reasonFlagsYAML})
	rig.segments = map[string][]byte{segObjectName: []byte(segDocMissing)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	ends := newEndpoints(corehttp.NewAdapter(rig.source))
	contexts := map[string]reasonContext{}

	for _, current := range reasonContexts() {
		contexts[current.name] = current
	}

	enum := []string{"STATIC", "TARGETING_MATCH", "SPLIT", "DISABLED", "UNKNOWN"}

	for _, tt := range reasonRows() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			current := contexts[tt.context]
			want := answerLine{Reason: tt.wantOFREP, Variant: tt.wantOFREPVariant}

			req := postBody(t, pathOFREPOne+tt.flag, current.ofrep())
			req.SetPathValue("flagKey", tt.flag)

			rec := httptest.NewRecorder()
			require.NoError(t, ends.one.Evaluate(rec, req))

			single := decodeAnswer(t, rec.Body.Bytes())
			require.Contains(t, enum, single.Reason)
			require.Equal(t, want.Reason, single.Reason)
			require.Equal(t, want.Variant, single.Variant)
			require.Equal(t, tt.wantDefaultRule, single.Metadata["semaphore_defaultRule"] == true)

			rec = httptest.NewRecorder()
			ends.bulk.ServeHTTP(rec, postBody(t, pathOFREPBulk, current.ofrep()))

			var bulk struct {
				Flags []struct {
					Key string `json:"key"`
					answerLine
				} `json:"flags"`
			}

			require.NoError(t, jsonv2.Unmarshal(rec.Body.Bytes(), &bulk, jsonkit.Lenient()))

			found := false

			for i := range bulk.Flags {
				if bulk.Flags[i].Key != tt.flag {
					continue
				}

				found = true

				require.Equal(t, want.Reason, bulk.Flags[i].Reason)
				require.Equal(t, tt.wantDefaultRule, bulk.Flags[i].Metadata["semaphore_defaultRule"] == true)
			}

			require.True(t, found)

			req = postBody(t, fmt.Sprintf(pathEval, tt.flag), current.v1())
			req.SetPathValue("flagKey", tt.flag)

			rec = httptest.NewRecorder()
			require.NoError(t, ends.eval.Handler(rec, req))
			require.Equal(t, tt.wantGOFF, decodeAnswer(t, rec.Body.Bytes()).Reason)
			require.NotContains(t, decodeAnswer(t, rec.Body.Bytes()).Metadata, "semaphore_defaultRule")
		})
	}
}
