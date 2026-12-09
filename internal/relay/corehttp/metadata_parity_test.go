package corehttp_test

import (
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

// metaFlagsYAML covers every way the metadata of an answer is built: own metadata (nested values, reserved names with
// odd values), none, a named and an unnamed rule, the default rule, a disabled flag, the rollouts, the experiment and a
// flag with a dynamic segment.
const metaFlagsYAML = `
own-meta:
  variations: {on: true, off: false}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: on}
  defaultRule: {name: default, variation: off}
  metadata:
    team: core
    nested: {list: [1, {deep: x}, null], flag: true, num: 1.5}
    evaluatedRuleName: own-value
own-reserved-odd:
  variations: {on: true, off: false}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: on}
  defaultRule: {name: default, variation: off}
  metadata:
    semaphore_cacheable: "yes"
    gofeatureflag_cacheable: 0
    other: {a: b}
own-rulename-only:
  variations: {on: true, off: false}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: on}
  defaultRule: {name: default, variation: off}
  metadata: {evaluatedRuleName: own-only}
own-rulename-number:
  variations: {on: true, off: false}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: on}
  defaultRule: {name: default, variation: off}
  metadata: {evaluatedRuleName: 5}
own-reserved-false:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
  metadata: {semaphore_cacheable: false, gofeatureflag_cacheable: false}
no-meta-static:
  variations: {a: alpha, b: beta}
  defaultRule: {name: default, variation: a}
no-meta-rule:
  variations: {on: true, off: false}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: on}
  defaultRule: {name: default, variation: off}
unnamed-rule:
  variations: {on: true, off: false}
  targeting:
    - {query: 'tier eq "vip"', variation: on}
  defaultRule: {variation: off}
disabled-flag:
  disable: true
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
  metadata: {team: core}
disabled-no-meta:
  disable: true
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
pct-flag:
  variations: {a: a, b: b}
  targeting:
    - {name: vip, query: 'tier eq "vip"', percentage: {a: 30, b: 70}}
  defaultRule: {name: default, percentage: {a: 50, b: 50}}
  metadata: {team: core}
progressive-flag:
  variations: {a: a, b: b}
  defaultRule:
    name: default
    progressiveRollout:
      initial: {variation: a, date: 2025-06-14T00:00:00Z}
      end: {variation: b, date: 2025-06-16T00:00:00Z}
scheduled-flag:
  variations: {old: old, new: new}
  targeting:
    - {name: vip, query: 'tier eq "vip"', variation: old}
  defaultRule: {name: default, variation: old}
  metadata: {team: core}
  scheduledRollout:
    - date: 2025-06-01T00:00:00Z
      defaultRule: {name: default, percentage: {old: 50, new: 50}}
    - date: 2030-01-01T00:00:00Z
      defaultRule: {name: default, variation: new}
experiment-flag:
  variations: {a: a, b: b}
  experimentation:
    start: 2025-06-01T00:00:00Z
    end: 2025-07-01T00:00:00Z
  defaultRule: {name: default, percentage: {a: 50, b: 50}}
dyn-flag:
  variations: {on: true, off: false}
  metadata: {semaphore_cacheable: true, gofeatureflag_cacheable: true, team: core}
  targeting:
    - {name: vip, query: 'targetingKey eq "vip"', variation: on}
    - {name: audience, query: 'targetingKey in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
dyn-no-meta:
  variations: {on: true, off: false}
  targeting:
    - {name: audience, query: 'targetingKey in segment("audience")', variation: on}
  defaultRule: {name: default, variation: off}
`

// metaContext is a request context of the metadata parity test.
type metaContext struct{ name, key, tier, date string }

func (c metaContext) ofrep() string {
	fields := []string{}
	if c.key != "" {
		fields = append(fields, `"targetingKey":"`+c.key+`"`)
	}

	if c.tier != "" {
		fields = append(fields, `"tier":"`+c.tier+`"`)
	}

	if c.date != "" {
		fields = append(fields, `"semaphore":{"currentDateTime":"`+c.date+`"}`)
	}

	return `{"context":{` + strings.Join(fields, ",") + `}}`
}

func (c metaContext) v1() string {
	custom := []string{}
	if c.tier != "" {
		custom = append(custom, `"tier":"`+c.tier+`"`)
	}

	if c.date != "" {
		custom = append(custom, `"semaphore":{"currentDateTime":"`+c.date+`"}`)
	}

	return `{"evaluationContext":{"key":"` + c.key + `","custom":{` + strings.Join(custom, ",") +
		`}},"defaultValue":false}`
}

func metaContexts() []metaContext {
	return []metaContext{
		{name: tierVIP, key: tierVIP, tier: tierVIP},
		{name: statesOtherTier, key: "u2", tier: statesOtherTier},
		{name: "before", key: "u1", tier: tierVIP, date: "2020-01-01T00:00:00Z"},
		{name: "step", key: "u1", tier: statesOtherTier, date: "2025-06-15T12:00:00Z"},
		{name: "after", key: "u2", tier: statesOtherTier, date: "2031-01-01T00:00:00Z"},
	}
}

// The metadata of every answer is the same whatever the code does to build it: the full bodies of every route, for
// every kind of flag and outcome (own metadata with reserved names, rule names, the default rule, a disabled flag, the
// rollouts, the experiment, a dynamic segment that is not configured, and the error answers) were recorded with the
// code before the metadata was built at reload.
func TestMetadataParity_SameBodiesAsMain(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{connections: deadConnection(t), cold: true, flags: metaFlagsYAML})
	rig.segments = map[string][]byte{segObjectName: []byte(segDocMissing)}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject}, SegmentSources: []string{segObjectName},
		APIKeys: []string{tenantKey},
	}}

	rig.publish(t)
	rig.poll(t)

	ends := newEndpoints(corehttp.NewAdapter(rig.source))

	flags := append(flagNames(metaFlagsYAML), "missing-flag")

	var out strings.Builder

	section := func(title string, rec *httptest.ResponseRecorder, err error) {
		fmt.Fprintf(&out, "== %s\n%d %s etag=%s\n%s", title, rec.Code, rec.Header().Get(contentType),
			rec.Header().Get("ETag"), rec.Body.String())

		if err != nil {
			fmt.Fprintf(&out, "error: %v", err)
		}

		_, _ = out.WriteString("\n")
	}

	contexts := append(metaContexts(), metaContext{name: "no key", tier: "vip"})

	for _, current := range contexts {
		rec := httptest.NewRecorder()
		ends.bulk.ServeHTTP(rec, postBody(t, pathOFREPBulk, current.ofrep()))
		section(current.name+" ofrep bulk", rec, nil)

		rec = httptest.NewRecorder()
		err := ends.all.Handler(rec, postBody(t, pathAllFlags, current.v1()))
		section(current.name+" v1 allflags", rec, err)

		for _, flag := range flags {
			req := postBody(t, pathOFREPOne+flag, current.ofrep())
			req.SetPathValue("flagKey", flag)

			rec = httptest.NewRecorder()
			err = ends.one.Evaluate(rec, req)
			section(current.name+" ofrep "+flag, rec, err)

			req = postBody(t, fmt.Sprintf(pathEval, flag), current.v1())
			req.SetPathValue("flagKey", flag)

			rec = httptest.NewRecorder()
			err = ends.eval.Handler(rec, req)
			section(current.name+" v1 "+flag, rec, err)
		}
	}

	// invalid contexts and a type mismatch
	for _, body := range []string{`{"context":null}`, `{}`, `{"context":"x"}`} {
		req := postBody(t, pathOFREPOne+"own-meta", body)
		req.SetPathValue("flagKey", "own-meta")

		rec := httptest.NewRecorder()
		err := ends.one.Evaluate(rec, req)
		section("invalid "+body, rec, err)
	}

	req := postBody(t, fmt.Sprintf(pathEval, "own-meta"),
		`{"evaluationContext":{"key":"vip","custom":{"tier":"vip"}},"defaultValue":"text"}`)
	req.SetPathValue("flagKey", "own-meta")

	rec := httptest.NewRecorder()
	err := ends.eval.Handler(rec, req)
	section("v1 type mismatch", rec, err)

	fixture.Assert(t, fixturesFS, "parity/metadata_bodies.txt", out.String())
}
