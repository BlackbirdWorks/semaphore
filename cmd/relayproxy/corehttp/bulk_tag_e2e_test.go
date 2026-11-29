package corehttp_test

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
)

const (
	preTagPrefix = `"pt1-`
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

func bulkList(keys ...string) string {
	return `{"context":{"targetingKey":"u","tier":"vip","semaphore":{"flagList":["` + strings.Join(keys, `","`) + `"]}}}`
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

// A bulk request whose flags are all pre-taggable is answered 304 to the tag that it was issued, and no flag is
// evaluated for it (the relay counts no bulk evaluation); a request with a flag that has a scheduled rollout, an
// experimentation, a progressive rollout, or a segment that the flag set cannot resolve, is tagged by its body and
// evaluated again for its 304. The tag of a request that is not taggable never has the scheme of the other.
func TestBulkEvaluate_PreEvaluationTag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		body       string
		wantPreTag bool
	}{
		{name: "every flag of a flag set with time flags", body: `{"context":{"targetingKey":"u"}}`},
		{name: "static flags", body: bulkList("bool-flag", "string-flag", "json-flag"), wantPreTag: true},
		{name: "rule and percentage flags", body: bulkList("bool-flag", "bucket-flag"), wantPreTag: true},
		{name: "disabled flag", body: bulkList("disabled-flag"), wantPreTag: true},
		{name: "names that the flag set does not hold", body: bulkList("no-such-flag"), wantPreTag: true},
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
			require.NotEmpty(t, tag)
			assert.Equal(t, tt.wantPreTag, strings.HasPrefix(tag, preTagPrefix), "the scheme of the tag: %s", tag)

			evaluated := bulkCount(t, rig)
			assert.InDelta(t, 1, evaluated, 0)

			status, header, again := bulkPost(t, rig, tenantKey, tt.body, tag)
			assert.Equal(t, http.StatusNotModified, status)
			assert.Equal(t, tag, header.Get("ETag"))
			assert.Empty(t, again)

			wantCount := evaluated + 1
			if tt.wantPreTag {
				wantCount = evaluated
			}

			assert.InDelta(t, wantCount, bulkCount(t, rig), 0, "a pre-evaluation tag is answered without an evaluation")

			// the tag that was not made for the request is not accepted
			foreign := `"pt1-00000000000000000000000000000000"`
			status, _, full := bulkPost(t, rig, tenantKey, tt.body, foreign)
			assert.Equal(t, http.StatusOK, status)
			assert.Equal(t, body, full, "the same answer")
		})
	}
}

// A tag does not outlive its flag set: a reload that changes a flag, adds one, or moves the request to another flag set
// answers the old tag with the full answer and a new tag; a reload that publishes the same flags keeps the tag.
func TestBulkEvaluate_PreEvaluationTagAfterAReload(t *testing.T) {
	t.Parallel()

	const edited = "a: alpha"

	staticList := bulkList("bool-flag", "string-flag")

	tests := []struct {
		reload     func(rig *v2)
		name       string
		body       string
		wantStatus int
		wantBody   string
	}{
		{
			name: "same flags republished", body: staticList, wantStatus: http.StatusNotModified,
			reload: func(*v2) {},
		},
		{
			name: "a requested flag edited", body: staticList, wantStatus: http.StatusOK, wantBody: `"value":"gamma"`,
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(strings.Replace(timeFlagsYAML, edited, "a: gamma", 1))
			},
		},
		{
			name: "a flag added", body: staticList, wantStatus: http.StatusOK, wantBody: `"value":"alpha"`,
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(timeFlagsYAML + "added-flag:\n  variations: {on: true}\n  defaultRule: {variation: on}\n")
			},
		},
		{
			name: "a flag that is not requested edited", body: staticList, wantStatus: http.StatusOK,
			wantBody: `"value":"alpha"`,
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(strings.Replace(timeFlagsYAML, "{low: 1, high: 42}", "{low: 2, high: 42}", 1))
			},
		},
		{
			name: "a requested flag made a scheduled one", body: staticList, wantStatus: http.StatusOK,
			wantBody: `"value":"alpha"`,
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(strings.Replace(timeFlagsYAML, "string-flag:\n  variations: {a: alpha, b: beta}\n  defaultRule: {name: default, variation: a}\n",
					"string-flag:\n  variations: {a: alpha, b: beta}\n  defaultRule: {name: default, variation: a}\n  scheduledRollout:\n    - date: 2030-01-01T00:00:00Z\n      defaultRule: {name: default, variation: b}\n", 1))
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2With(t, &v2Options{flags: timeFlagsYAML})

			_, header, _ := bulkPost(t, rig, tenantKey, tt.body, "")
			tag := header.Get("ETag")
			require.True(t, strings.HasPrefix(tag, preTagPrefix), tag)

			tt.reload(rig)
			rig.publish(t)
			rig.poll(t)

			status, header, answer := bulkPost(t, rig, tenantKey, tt.body, tag)
			assert.Equal(t, tt.wantStatus, status)
			assert.Contains(t, answer, tt.wantBody)

			if tt.wantStatus == http.StatusOK {
				assert.NotEqual(t, tag, header.Get("ETag"), "the new answer has a new tag")

				// the new tag is the one that the new flags keep answering
				status, _, _ = bulkPost(t, rig, tenantKey, tt.body, header.Get("ETag"))
				assert.Equal(t, http.StatusNotModified, status)
			}
		})
	}
}

// Two flag sets with the same flags have two tags, and a tag of one is not accepted by the other.
func TestBulkEvaluate_PreEvaluationTagOfAnotherFlagSet(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	rig.sets = append(rig.sets, controlplane.FlagSet{
		Name: otherSetName, Sources: []string{flagsObject}, APIKeys: []string{otherKey},
	})
	rig.publish(t)
	rig.poll(t)

	request := bulkList("bool-flag", "string-flag")

	_, header, tenantBody := bulkPost(t, rig, tenantKey, request, "")
	tenantTag := header.Get("ETag")

	_, header, otherBody := bulkPost(t, rig, otherKey, request, "")
	otherTag := header.Get("ETag")

	require.True(t, strings.HasPrefix(tenantTag, preTagPrefix), tenantTag)
	require.True(t, strings.HasPrefix(otherTag, preTagPrefix), otherTag)
	assert.NotEqual(t, tenantTag, otherTag)
	assert.Equal(t, tenantBody, otherBody, "the same flags, the same answer")

	count := bulkCount(t, rig)

	status, _, _ := bulkPost(t, rig, otherKey, request, tenantTag)
	assert.Equal(t, http.StatusOK, status, "the tag of another flag set")
	assert.InDelta(t, count+1, bulkCount(t, rig), 0)

	status, _, _ = bulkPost(t, rig, otherKey, request, otherTag)
	assert.Equal(t, http.StatusNotModified, status)
	assert.InDelta(t, count+1, bulkCount(t, rig), 0)
}
