package corehttp_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
)

const (
	plainBody    = `{"context":{"targetingKey":"u"}}`
	otherKey     = "other-key"
	otherSetName = "other"
)

// timeFlagsYAML adds to the flags of the equivalence tests the flags that a pre-evaluation tag must not cover: an
// experimentation, a progressive rollout of the default rule and of a rule, and a segment that no source defines.
const timeFlagsYAML = flagsYAML + `
experiment-flag:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
  experimentation:
    start: 2025-06-10T00:00:00Z
    end: 2025-06-20T00:00:00Z
ramp-default-flag:
  variations: {on: true, off: false}
  defaultRule:
    name: ramp
    progressiveRollout:
      initial: {variation: off, percentage: 0, date: 2025-06-01T00:00:00Z}
      end: {variation: on, percentage: 100, date: 2025-07-01T00:00:00Z}
ramp-rule-flag:
  variations: {on: true, off: false}
  targeting:
    - name: ramp
      query: 'tier eq "vip"'
      progressiveRollout:
        initial: {variation: off, percentage: 0, date: 2025-06-01T00:00:00Z}
        end: {variation: on, percentage: 100, date: 2025-07-01T00:00:00Z}
  defaultRule: {name: default, variation: off}
ghost-segment-flag:
  variations: {on: true, off: false}
  targeting:
    - {name: ghost, query: 'targetingKey in segment("ghost")', variation: on}
  defaultRule: {name: default, variation: off}
`

// stringFlagYAML is the string-flag of flagsYAML, and scheduledStringFlagYAML the same flag with a rollout that is not
// due yet: the answer stays the same, and the flag is no longer pre-taggable.
const (
	stringFlagYAML = "string-flag:\n  variations: {a: alpha, b: beta}\n" +
		"  defaultRule: {name: default, variation: a}\n"
	scheduledStep = "  scheduledRollout:\n    - date: 2030-01-01T00:00:00Z\n" +
		"      defaultRule: {name: default, variation: b}\n"
	addedFlagYAML = "added-flag:\n  variations: {on: true}\n  defaultRule: {variation: on}\n"
)

func bulkList(keys ...string) string {
	return `{"context":{"targetingKey":"u","tier":"vip","semaphore":{"flagList":["` + strings.Join(
		keys,
		`","`,
	) + `"]}}}`
}

// bulkCount is the number of bulk evaluations that the relay counted: a request that was answered without evaluating
// a flag is not one.
func bulkCount(tb testing.TB, rig *v2) float64 {
	tb.Helper()

	families, err := rig.metrics.Registry.Gather()
	require.NoError(tb, err)

	for _, family := range families {
		if strings.HasSuffix(family.GetName(), "_all_flag_evaluations_total") {
			return family.GetMetric()[0].GetCounter().GetValue()
		}
	}

	require.FailNow(tb, "the counter of the bulk evaluations is not there")

	return 0
}

func bulkPost(tb testing.TB, rig *v2, key, body, ifNoneMatch string) (int, http.Header, string) {
	tb.Helper()

	headers := keyHeader(key)
	if ifNoneMatch != "" {
		headers.Set("If-None-Match", ifNoneMatch)
	}

	status, header, out := do(tb, http.MethodPost, rig.url+pathOFREPBulk, body, headers)

	return status, header, string(out)
}

// A bulk request whose flags are all pre-taggable is answered 304 to the tag of an answer that the relay sent, and no
// flag is evaluated for it (the relay counts no bulk evaluation); a request with a flag that has a scheduled rollout,
// an experimentation, a progressive rollout, or a segment that the flag set cannot resolve, is evaluated again for its
// 304. The tag is the one of the body in both cases.
func TestBulkEvaluate_AnsweredWithoutAnEvaluation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		body        string
		wantNoEvals bool
	}{
		{name: "every flag of a flag set with time flags", body: plainBody},
		{name: "static flags", body: bulkList("bool-flag", "string-flag", "json-flag"), wantNoEvals: true},
		{name: "rule and percentage flags", body: bulkList("bool-flag", "bucket-flag"), wantNoEvals: true},
		{name: "disabled flag", body: bulkList("disabled-flag"), wantNoEvals: true},
		{name: "names that the flag set does not hold", body: bulkList("no-such-flag"), wantNoEvals: true},
		{name: "one scheduled flag among static ones", body: bulkList("bool-flag", "scheduled-over-flag")},
		{name: "scheduled rollout that is over", body: bulkList("scheduled-over-flag")},
		{name: "scheduled rollout that did not start", body: bulkList("scheduled-future-flag")},
		{name: "experimentation", body: bulkList("experiment-flag")},
		{name: "progressive rollout of the default rule", body: bulkList("ramp-default-flag")},
		{name: "progressive rollout of a rule", body: bulkList("ramp-rule-flag")},
		{name: "segment that no source defines", body: bulkList("ghost-segment-flag")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2With(t, &v2Options{flags: timeFlagsYAML})

			status, header, body := bulkPost(t, rig, tenantKey, tt.body, "")
			require.Equal(t, http.StatusOK, status)

			tag := header.Get("ETag")
			require.Regexp(t, `^"\d+-[0-9a-f]{40}"$`, tag, "the tag of the body")

			evaluated := bulkCount(t, rig)
			assert.InDelta(t, 1, evaluated, 0)

			status, header, again := bulkPost(t, rig, tenantKey, tt.body, tag)
			assert.Equal(t, http.StatusNotModified, status)
			assert.Equal(t, tag, header.Get("ETag"))
			assert.Empty(t, again)

			wantCount := evaluated + 1
			if tt.wantNoEvals {
				wantCount = evaluated
			}

			assert.InDelta(t, wantCount, bulkCount(t, rig), 0, "evaluations of the revalidation")

			// a tag that is not the one of the answer is not accepted
			status, _, full := bulkPost(t, rig, tenantKey, tt.body, `"0-0000000000000000000000000000000000000000"`)
			assert.Equal(t, http.StatusOK, status)
			assert.Equal(t, body, full, "the same answer")
		})
	}
}

// A reload does not change what a client is told: the old tag is accepted when the answer is the same, and only then.
// The request that names the flags that did not change is still answered with no evaluation; the one whose flag
// changed is evaluated, and its new tag is then answered with none.
func TestBulkEvaluate_AfterAReload(t *testing.T) {
	t.Parallel()

	const edited = "a: alpha"

	staticList := bulkList("bool-flag", "string-flag")

	tests := []struct {
		reload          func(rig *v2)
		name            string
		body            string
		wantBody        string
		wantStatus      int
		wantEvaluations float64
		// wantNewTagEvaluations is what the answer to the new tag costs: an evaluation when the request is not
		// pre-taggable.
		wantNewTagEvaluations float64
	}{
		{
			name: "same flags republished", body: staticList, wantStatus: http.StatusNotModified,
			reload: func(*v2) {},
		},
		{
			name: "a requested flag edited", body: staticList, wantStatus: http.StatusOK, wantBody: `"value":"gamma"`,
			wantEvaluations: 1,
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(strings.Replace(timeFlagsYAML, edited, "a: gamma", 1))
			},
		},
		{
			name: "a flag added that is not requested", body: staticList, wantStatus: http.StatusNotModified,
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(timeFlagsYAML + addedFlagYAML)
			},
		},
		{
			name: "a flag that is not requested edited", body: staticList, wantStatus: http.StatusNotModified,
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(
					strings.Replace(timeFlagsYAML, "{low: 1, high: 42}", "{low: 2, high: 42}", 1),
				)
			},
		},
		{
			name: "a flag added to every flag", body: plainBody,
			wantStatus: http.StatusOK, wantBody: `"key":"added-flag"`, wantEvaluations: 1, wantNewTagEvaluations: 1,
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(timeFlagsYAML + addedFlagYAML)
			},
		},
		{
			name: "a requested flag made a scheduled one", body: staticList, wantStatus: http.StatusNotModified,
			wantEvaluations: 1,
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(
					strings.Replace(timeFlagsYAML, stringFlagYAML, stringFlagYAML+scheduledStep, 1),
				)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2With(t, &v2Options{flags: timeFlagsYAML})

			_, header, _ := bulkPost(t, rig, tenantKey, staticList, "")
			tag := header.Get("ETag")

			if tt.body != staticList {
				_, header, _ = bulkPost(t, rig, tenantKey, tt.body, "")
				tag = header.Get("ETag")
			}

			tt.reload(rig)
			rig.publish(t)
			rig.poll(t)

			before := bulkCount(t, rig)
			status, header, answer := bulkPost(t, rig, tenantKey, tt.body, tag)
			assert.Equal(t, tt.wantStatus, status)
			assert.Contains(t, answer, tt.wantBody)
			assert.InDelta(t, before+tt.wantEvaluations, bulkCount(t, rig), 0, "evaluations after the reload")

			if tt.wantStatus == http.StatusOK {
				assert.NotEqual(t, tag, header.Get("ETag"), "the new answer has a new tag")

				// the new tag is the one that the new flags keep answering, with no evaluation
				status, _, _ = bulkPost(t, rig, tenantKey, tt.body, header.Get("ETag"))
				assert.Equal(t, http.StatusNotModified, status)
				assert.InDelta(t, before+tt.wantEvaluations+tt.wantNewTagEvaluations, bulkCount(t, rig), 0,
					"evaluations of the new tag")
			}
		})
	}
}

// Two flag sets with the same flags give the same answer and the same tag, but the answer of one is not remembered for
// the other: the first request of the second is evaluated, and the next ones are not.
func TestBulkEvaluate_AnotherFlagSet(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	rig.sets = append(rig.sets, controlplane.FlagSet{
		Name: otherSetName, Sources: []string{flagsObject}, APIKeys: []string{otherKey},
	})
	rig.publish(t)
	rig.poll(t)

	request := bulkList("bool-flag", "string-flag")

	_, header, tenantBody := bulkPost(t, rig, tenantKey, request, "")
	tag := header.Get("ETag")

	_, header, otherBody := bulkPost(t, rig, otherKey, request, "")
	assert.Equal(t, tag, header.Get("ETag"), "the same flags, the same tag")
	assert.Equal(t, tenantBody, otherBody, "the same flags, the same answer")

	count := bulkCount(t, rig)

	status, _, _ := bulkPost(t, rig, otherKey, request, tag)
	assert.Equal(t, http.StatusNotModified, status)
	assert.InDelta(t, count, bulkCount(t, rig), 0, "the answer of the flag set was sent to its own key before")

	fresh := bulkList("json-flag")

	_, header, _ = bulkPost(t, rig, tenantKey, fresh, "")
	count = bulkCount(t, rig)

	status, _, _ = bulkPost(t, rig, otherKey, fresh, header.Get("ETag"))
	assert.Equal(t, http.StatusNotModified, status)
	assert.InDelta(t, count+1, bulkCount(t, rig), 0, "the answer was sent to the other key: this key is evaluated")
}

// A request for every flag of a flag set that has no flag decided by time is remembered as a whole: a published change
// to any flag is evaluated once, and answers 304 when the result for the request is the same.
func TestBulkEvaluate_EveryFlagAfterAReload(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{flags: loadtest.ManyFlagsYAML(20)})

	_, header, _ := bulkPost(t, rig, tenantKey, plainBody, "")
	tag := header.Get("ETag")

	evaluated := bulkCount(t, rig)

	status, _, _ := bulkPost(t, rig, tenantKey, plainBody, tag)
	assert.Equal(t, http.StatusNotModified, status)
	assert.InDelta(t, evaluated, bulkCount(t, rig), 0, "remembered")

	// the rule of flag-1 matches another user: the answer to this context is the same
	rig.flags[flagsObject] = []byte(strings.Replace(loadtest.ManyFlagsYAML(20), `user-1"`, `user-77"`, 1))
	rig.publish(t)
	rig.poll(t)

	status, _, body := bulkPost(t, rig, tenantKey, plainBody, tag)
	assert.Equal(t, http.StatusNotModified, status, "the same result, the same tag")
	assert.Empty(t, body)
	assert.InDelta(t, evaluated+1, bulkCount(t, rig), 0, "the flag set changed: evaluated once")

	status, _, _ = bulkPost(t, rig, tenantKey, plainBody, tag)
	assert.Equal(t, http.StatusNotModified, status)
	assert.InDelta(t, evaluated+1, bulkCount(t, rig), 0, "and remembered")
}
