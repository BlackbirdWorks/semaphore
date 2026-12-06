package corehttp_test

import (
	jsonv2 "encoding/json/v2"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	unknownKey   = "unknown"
	configAll    = `{}`
	configList   = `{"flags":["bool-flag","string-flag"]}`
	configOther  = `{"flags":["number-flag"]}`
	configBroken = `{`
	// stringFlagEdited is the string-flag of flagsYAML with another variation value.
	stringFlagEdited = "a: gamma"
	// oddFlagYAML is a flag whose key the JSON encoding escapes: the tag of the flag change body is the one of the
	// bytes that are sent.
	oddFlagYAML = "\"odd<&>flag\":\n  variations: {on: true}\n  defaultRule: {variation: on}\n"
)

type conditional struct {
	tag    string
	body   string
	status int
}

// conditionalGet sends the request with the tag (none when empty) and returns what the relay answered.
func conditionalGet(tb testing.TB, rig *v2, method, path, body, key, ifNoneMatch string) (conditional, http.Header) {
	tb.Helper()

	headers := keyHeader(key)
	if ifNoneMatch != "" {
		headers.Set("If-None-Match", ifNoneMatch)
	}

	status, header, out := do(tb, method, rig.url+path, body, headers)

	return conditional{status: status, tag: header.Get("ETag"), body: string(out)}, header
}

// The flag change endpoint tags the body it sends (a length and a SHA-1, as before), answers 304 to the tag of the
// current body with nothing built, and gives a new tag to a request that holds the tag of a body that changed. Whatever
// the answer, the tag names the bytes that come with it.
func TestE2E_FlagChangeConditional(t *testing.T) {
	t.Parallel()

	tests := []struct {
		reload     func(rig *v2)
		name       string
		key        string
		wantStatus int
		wantSame   bool
	}{
		{name: "the same flags", wantStatus: http.StatusNotModified, wantSame: true, reload: func(*v2) {}},
		{
			name: "the same flags republished", wantStatus: http.StatusNotModified, wantSame: true,
			reload: func(rig *v2) { rig.flags[flagsObject] = []byte(flagsYAML) },
		},
		{
			name: "a flag edited", wantStatus: http.StatusOK,
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(strings.Replace(flagsYAML, "a: alpha", stringFlagEdited, 1))
			},
		},
		{
			name: "a flag added", wantStatus: http.StatusOK,
			reload: func(rig *v2) { rig.flags[flagsObject] = []byte(flagsYAML + addedFlagYAML) },
		},
		{
			name: "a key that escapes in JSON", wantStatus: http.StatusOK,
			reload: func(rig *v2) { rig.flags[flagsObject] = []byte(flagsYAML + oddFlagYAML) },
		},
		{
			name: "another flag set with other flags", key: otherKey, wantStatus: http.StatusOK,
			reload: func(rig *v2) {
				rig.flags[otherSetName] = []byte(addedFlagYAML)
				rig.sets = append(rig.sets, flagspec.FlagSet{
					Name: otherSetName, Sources: []string{otherSetName}, APIKeys: []string{otherKey},
				})
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2(t)

			first, _ := conditionalGet(t, rig, http.MethodGet, pathChange, "", tenantKey, "")
			require.Equal(t, http.StatusOK, first.status)
			assert.Equal(t, middleware.BodyTag([]byte(first.body)), first.tag, "the tag of the bytes that are sent")

			again, _ := conditionalGet(t, rig, http.MethodGet, pathChange, "", tenantKey, first.tag)
			assert.Equal(t, http.StatusNotModified, again.status)
			assert.Equal(t, first.tag, again.tag)
			assert.Empty(t, again.body)

			tt.reload(rig)
			rig.publish(t)
			rig.poll(t)

			key := tt.key
			if key == "" {
				key = tenantKey
			}

			after, _ := conditionalGet(t, rig, http.MethodGet, pathChange, "", key, first.tag)
			assert.Equal(t, tt.wantStatus, after.status)

			if tt.wantStatus == http.StatusNotModified {
				assert.Equal(t, first.tag, after.tag)
				assert.Empty(t, after.body)

				return
			}

			assert.NotEqual(t, first.tag, after.tag, "a body that changed has another tag")
			assert.Equal(t, middleware.BodyTag([]byte(after.body)), after.tag, "the tag of the bytes that are sent")

			// the new tag is the one of the new body
			revalidated, _ := conditionalGet(t, rig, http.MethodGet, pathChange, "", key, after.tag)
			assert.Equal(t, http.StatusNotModified, revalidated.status)
			assert.Empty(t, revalidated.body)
		})
	}
}

// An answer that is not a success carries no tag, and a request that holds a tag does not turn it into a 304.
func TestE2E_ConditionalErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		method     string
		path       string
		body       string
		key        string
		wantStatus int
	}{
		{
			name:       "flag change unknown key",
			method:     http.MethodGet,
			path:       pathChange,
			key:        unknownKey,
			wantStatus: http.StatusUnauthorized,
		},
		{
			name: "flag change admin key", method: http.MethodGet, path: pathChange, key: adminKey,
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "configuration unknown key",
			method:     http.MethodPost,
			path:       pathConfig,
			body:       configAll,
			key:        unknownKey,
			wantStatus: http.StatusUnauthorized,
		},
		{
			name: "configuration a body that is not JSON", method: http.MethodPost, path: pathConfig,
			body: configBroken, key: tenantKey, wantStatus: http.StatusBadRequest,
		},
		{
			name: "bulk a body that is not JSON", method: http.MethodPost, path: pathOFREPBulk, body: configBroken,
			key: tenantKey, wantStatus: http.StatusBadRequest,
		},
		{
			name: "bulk unknown key", method: http.MethodPost, path: pathOFREPBulk, body: plainBody, key: unknownKey,
			wantStatus: http.StatusUnauthorized,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2(t)

			for _, match := range []string{"*", `"0-da39a3ee5e6b4b0d3255bfef95601890afd80709"`} {
				got, _ := conditionalGet(t, rig, tt.method, tt.path, tt.body, tt.key, match)

				assert.Equal(t, tt.wantStatus, got.status, match)
				assert.Empty(t, got.tag, match)
				assert.NotEmpty(t, got.body, match)
			}
		})
	}
}

// The configuration endpoint tags what its answer is made of, before it builds it: a request that holds the tag is
// answered 304 with Last-Modified and no body; a tag never validates another list, another flag set with other flags,
// or a flag that was edited; whenever two answers share a tag they are the same bytes.
func TestE2E_FlagConfigurationConditional(t *testing.T) {
	t.Parallel()

	tests := []struct {
		reload     func(rig *v2)
		name       string
		body       string
		key        string
		wantStatus int
	}{
		{name: "every flag nothing changed", body: configAll, wantStatus: http.StatusNotModified, reload: func(*v2) {}},
		{name: "a list nothing changed", body: configList, wantStatus: http.StatusNotModified, reload: func(*v2) {}},
		{
			name: "every flag republished", body: configAll, wantStatus: http.StatusNotModified,
			reload: func(rig *v2) { rig.flags[flagsObject] = []byte(flagsYAML) },
		},
		{
			name: "every flag a flag edited", body: configAll, wantStatus: http.StatusOK,
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(strings.Replace(flagsYAML, "a: alpha", stringFlagEdited, 1))
			},
		},
		{
			name: "every flag a flag added", body: configAll, wantStatus: http.StatusOK,
			reload: func(rig *v2) { rig.flags[flagsObject] = []byte(flagsYAML + addedFlagYAML) },
		},
		{
			name: "a list a listed flag edited", body: configList, wantStatus: http.StatusOK,
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(strings.Replace(flagsYAML, "a: alpha", stringFlagEdited, 1))
			},
		},
		{
			name: "a list a flag that is not listed edited", body: configList, wantStatus: http.StatusNotModified,
			reload: func(rig *v2) {
				rig.flags[flagsObject] = []byte(
					strings.Replace(flagsYAML, "{low: 1, high: 42}", "{low: 2, high: 42}", 1),
				)
			},
		},
		{
			name: "a list a flag added", body: configList, wantStatus: http.StatusNotModified,
			reload: func(rig *v2) { rig.flags[flagsObject] = []byte(flagsYAML + addedFlagYAML) },
		},
		{
			name: "another flag set with other flags", body: configAll, key: otherKey, wantStatus: http.StatusOK,
			reload: func(rig *v2) {
				rig.flags[otherSetName] = []byte(addedFlagYAML)
				rig.sets = append(rig.sets, flagspec.FlagSet{
					Name: otherSetName, Sources: []string{otherSetName}, APIKeys: []string{otherKey},
				})
			},
		},
		{
			name: "another flag set with the same flags", body: configAll, key: otherKey,
			wantStatus: http.StatusNotModified,
			reload: func(rig *v2) {
				rig.sets = append(rig.sets, flagspec.FlagSet{
					Name: otherSetName, Sources: []string{flagsObject}, APIKeys: []string{otherKey},
				})
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2(t)

			first, firstHeader := conditionalGet(t, rig, http.MethodPost, pathConfig, tt.body, tenantKey, "")
			require.Equal(t, http.StatusOK, first.status)
			require.NotEmpty(t, first.tag)

			again, againHeader := conditionalGet(t, rig, http.MethodPost, pathConfig, tt.body, tenantKey, first.tag)
			assert.Equal(t, http.StatusNotModified, again.status)
			assert.Equal(t, first.tag, again.tag)
			assert.Empty(t, again.body)
			assert.Equal(
				t,
				firstHeader.Get("Last-Modified"),
				againHeader.Get("Last-Modified"),
				"the 304 carries Last-Modified",
			)
			assert.NotEmpty(t, againHeader.Get("Last-Modified"))

			tt.reload(rig)
			rig.publish(t)
			rig.poll(t)

			key := tt.key
			if key == "" {
				key = tenantKey
			}

			after, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, tt.body, key, first.tag)
			assert.Equal(t, tt.wantStatus, after.status)

			fresh, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, tt.body, key, "")
			require.Equal(t, http.StatusOK, fresh.status)

			if tt.wantStatus == http.StatusNotModified {
				assert.Empty(t, after.body)
				assert.Equal(t, first.tag, fresh.tag)
				// a tag that is the same names the same bytes
				assert.JSONEq(t, first.body, fresh.body)

				return
			}

			assert.NotEqual(t, first.tag, after.tag)
			assert.NotEqual(t, first.tag, fresh.tag, "a body that changed has another tag")
			assert.Equal(t, fresh.tag, after.tag)
			assert.Equal(t, fresh.body, after.body)
		})
	}
}

// Two lists of one flag set have two tags, and a tag is never accepted for the other list.
func TestE2E_FlagConfigurationTagsOfLists(t *testing.T) {
	t.Parallel()

	rig := newV2(t)

	all, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, configAll, tenantKey, "")
	list, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, configList, tenantKey, "")
	other, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, configOther, tenantKey, "")

	assert.NotEqual(t, all.tag, list.tag)
	assert.NotEqual(t, all.tag, other.tag)
	assert.NotEqual(t, list.tag, other.tag)

	for _, tag := range []string{all.tag, other.tag} {
		got, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, configList, tenantKey, tag)
		assert.Equal(t, http.StatusOK, got.status, "the tag of another list")
		assert.Equal(t, list.body, got.body)
	}

	weak, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, configList, tenantKey, "W/"+list.tag)
	assert.Equal(t, http.StatusNotModified, weak.status, "a weak tag matches")

	several, _ := conditionalGet(t, rig, http.MethodPost, pathConfig, configList, tenantKey, all.tag+", "+list.tag)
	assert.Equal(t, http.StatusNotModified, several.status, "a list of tags that holds it")
}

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

// bulkCount is the number of bulk evaluations that the relay ran: the bulk answers it counted, less those it answered
// 304 from the remembered tag without evaluating a flag (they count as answers, see bulkAnswers).
func bulkCount(tb testing.TB, rig *v2) float64 {
	tb.Helper()

	return bulkAnswers(tb, rig) - answerCounter(tb, rig, "_all_flag_not_modified_total")
}

// bulkAnswers is the number of bulk answers that the relay counted: a 200 and a 304 count alike.
func bulkAnswers(tb testing.TB, rig *v2) float64 {
	tb.Helper()

	return answerCounter(tb, rig, "_all_flag_evaluations_total")
}

// answerCounter is the value of the counter whose name ends with suffix.
func answerCounter(tb testing.TB, rig *v2, suffix string) float64 {
	tb.Helper()

	families, err := rig.metrics.Registry.Gather()
	require.NoError(tb, err)

	for _, family := range families {
		if strings.HasSuffix(family.GetName(), suffix) {
			return family.GetMetric()[0].GetCounter().GetValue()
		}
	}

	require.FailNow(tb, "the counter is not there", suffix)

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
	rig.sets = append(rig.sets, flagspec.FlagSet{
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

const (
	changeOpenObject = "flags-open"
	changeOpenSet    = "public-set"
	changeTenantFlag = "string-flag"
	changeOpenYAML   = `
open-a:
  variations: {on: true, off: false}
  defaultRule: {name: default, variation: on}
open-b:
  variations: {x: 1, y: 2}
  defaultRule: {name: default, variation: x}
`
)

type changeAnswer struct {
	Flags map[string]uint32 `json:"flags"`
	Hash  uint32            `json:"hash"`
}

func getChange(t *testing.T, url string, headers http.Header) changeAnswer {
	t.Helper()

	status, _, body := do(t, http.MethodGet, url+pathChange, "", headers)
	require.Equal(t, http.StatusOK, status, string(body))

	var got changeAnswer
	require.NoError(t, jsonv2.Unmarshal(body, &got, jsonkit.Lenient()))

	return got
}

// The flag change endpoint of the real relay wiring answers for a flag set with a key and for the public flag set
// (never the 500 of a flag set without hashes), and after a reload only the hash of the flag that changed moves.
func TestE2E_FlagChangeAnswersAfterAReload(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{})
	rig.flags[changeOpenObject] = []byte(changeOpenYAML)
	rig.sets = append(rig.sets, flagspec.FlagSet{Name: changeOpenSet, Sources: []string{changeOpenObject}})
	rig.publish(t)
	rig.poll(t)

	tests := []struct {
		name    string
		headers http.Header
		object  string
		yaml    string
		changed string
		after   string
	}{
		{
			name: "a flag set with a key", headers: keyHeader(tenantKey), object: flagsObject, yaml: flagsYAML,
			changed: changeTenantFlag, after: strings.Replace(flagsYAML, "a: alpha", "a: gamma", 1),
		},
		{
			name: "the public flag set", headers: http.Header{}, object: changeOpenObject, yaml: changeOpenYAML,
			changed: "open-b", after: strings.Replace(changeOpenYAML, "x: 1", "x: 3", 1),
		},
	}

	before := make([]changeAnswer, len(tests))

	for i, tt := range tests {
		before[i] = getChange(t, rig.url, tt.headers)
		require.NotEmpty(t, before[i].Flags, tt.name)
		require.Contains(t, before[i].Flags, tt.changed, tt.name)
	}

	for _, tt := range tests {
		rig.flags[tt.object] = []byte(tt.after)
	}

	rig.publish(t)
	rig.poll(t)

	for i, tt := range tests {
		after := getChange(t, rig.url, tt.headers)

		assert.NotEqual(t, before[i].Hash, after.Hash, tt.name)
		require.Len(t, after.Flags, len(before[i].Flags), tt.name)

		for key, hash := range before[i].Flags {
			if key == tt.changed {
				assert.NotEqual(t, hash, after.Flags[key], "%s: %s changed", tt.name, key)

				continue
			}

			assert.Equal(t, hash, after.Flags[key], "%s: %s did not change", tt.name, key)
		}
	}
}
