package corehttp_test

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// The flag set of the schedule tests is loaded once and never changed. The clock of the relay is frozen at
// clocktest.Instant (2025-06-15T12:00:00Z), so every date below is relative to it: S is one hour later, E two hours.
//
// A client moves time by sending currentDateTime in its evaluation context; a client that sends nothing is evaluated
// at the clock of the relay, which is the instant itself (the rows without a time).
const scheduleFlags = `
step-flag:
  variations: {old: old, new: new}
  defaultRule: {name: default, variation: old}
  scheduledRollout:
    - date: 2025-06-15T13:00:00Z
      defaultRule: {name: default, variation: new}
window-flag:
  variations: {on: on, off: off}
  defaultRule: {name: default, variation: on}
  experimentation:
    start: 2025-06-15T13:00:00Z
    end: 2025-06-15T14:00:00Z
ramp-flag:
  variations: {old: old, new: new}
  defaultRule:
    name: ramp
    progressiveRollout:
      initial: {variation: old, percentage: 0, date: 2025-06-15T13:00:00Z}
      end: {variation: new, percentage: 100, date: 2025-06-15T14:00:00Z}
past-step-flag:
  variations: {old: old, new: new}
  defaultRule: {name: default, variation: old}
  scheduledRollout:
    - date: 2025-06-14T12:00:00Z
      defaultRule: {name: default, variation: new}
ended-flag:
  variations: {on: on, off: off}
  defaultRule: {name: default, variation: on}
  experimentation:
    end: 2025-06-15T11:00:00Z
out-of-order-flag:
  variations: {old: old, mid: mid, new: new}
  defaultRule: {name: default, variation: old}
  scheduledRollout:
    - date: 2025-06-15T14:00:00Z
      defaultRule: {name: default, variation: new}
    - date: 2025-06-15T13:00:00Z
      defaultRule: {name: default, variation: mid}
now-step-flag:
  variations: {old: old, new: new}
  defaultRule: {name: default, variation: old}
  scheduledRollout:
    - date: 2025-06-15T12:00:00Z
      defaultRule: {name: default, variation: new}
next-nanosecond-step-flag:
  variations: {old: old, new: new}
  defaultRule: {name: default, variation: old}
  scheduledRollout:
    - date: 2025-06-15T12:00:00.000000001Z
      defaultRule: {name: default, variation: new}
previous-nanosecond-step-flag:
  variations: {old: old, new: new}
  defaultRule: {name: default, variation: old}
  scheduledRollout:
    - date: 2025-06-15T11:59:59.999999999Z
      defaultRule: {name: default, variation: new}
window-ends-now-flag:
  variations: {on: on, off: off}
  defaultRule: {name: default, variation: on}
  experimentation:
    end: 2025-06-15T12:00:00Z
window-ended-nanosecond-ago-flag:
  variations: {on: on, off: off}
  defaultRule: {name: default, variation: on}
  experimentation:
    end: 2025-06-15T11:59:59.999999999Z
window-starts-now-flag:
  variations: {on: on, off: off}
  defaultRule: {name: default, variation: on}
  experimentation:
    start: 2025-06-15T12:00:00Z
window-starts-next-nanosecond-flag:
  variations: {on: on, off: off}
  defaultRule: {name: default, variation: on}
  experimentation:
    start: 2025-06-15T12:00:00.000000001Z
static-flag:
  variations: {a: a, b: b}
  defaultRule: {name: default, variation: a}
`

const (
	outcomeDisabled   = "(DISABLED)"
	flagStep          = "step-flag"
	flagWindow        = "window-flag"
	flagRamp          = "ramp-flag"
	flagPastStep      = "past-step-flag"
	flagEnded         = "ended-flag"
	flagOutOfOrder    = "out-of-order-flag"
	flagStatic        = "static-flag"
	nameAllFlags      = "allflags"
	valueOldScheduled = "old"
	valueNewScheduled = "new"
)

// scheduleEndpoint sends the evaluation of one flag to one endpoint, with the evaluation time in the context under the
// key (semaphore or the legacy gofeatureflag), or without a time when at is zero. It returns what the client sees:
// the value, or "(DISABLED)" when the flag is disabled and the client would get its own default.
type scheduleEndpoint struct {
	// eval returns the outcome of the flag at the date.
	eval func(tb testing.TB, rig *v2, flag, key string, at time.Time) string
	name string
}

// contextAt is the JSON of the reserved attribute that carries the evaluation time ("" without one).
func contextAt(key string, at time.Time) string {
	if at.IsZero() {
		return ""
	}

	return `"` + key + `":{"currentDateTime":"` + at.Format(time.RFC3339Nano) + `"}`
}

func joinFields(fields ...string) string {
	kept := make([]string, 0, len(fields))

	for _, field := range fields {
		if field != "" {
			kept = append(kept, field)
		}
	}

	return strings.Join(kept, ",")
}

// outcomeOf reads the outcome of a flag from the JSON of an evaluation: the value, or "(REASON)" for a flag whose
// answer carries no value of its own.
func outcomeOf(tb testing.TB, raw jsontext.Value) string {
	tb.Helper()

	var answer struct {
		Value  any    `json:"value"`
		Reason string `json:"reason"`
	}

	require.NoError(tb, jsonv2.Unmarshal(raw, &answer, jsonkit.Lenient()))

	if answer.Reason == "DISABLED" {
		return outcomeDisabled
	}

	return fmt.Sprint(answer.Value)
}

func scheduleEndpoints() []scheduleEndpoint {
	return []scheduleEndpoint{
		{name: "OFREP single", eval: func(tb testing.TB, rig *v2, flag, key string, at time.Time) string {
			tb.Helper()

			body := `{"context":{` + joinFields(`"targetingKey":"u"`, contextAt(key, at)) + `}}`
			status, _, out := do(tb, http.MethodPost, rig.url+pathOFREPOne+flag, body, keyHeader(tenantKey))
			require.Equal(tb, http.StatusOK, status)

			return outcomeOf(tb, out)
		}},
		{name: "OFREP bulk", eval: func(tb testing.TB, rig *v2, flag, key string, at time.Time) string {
			tb.Helper()

			body := `{"context":{` + joinFields(`"targetingKey":"u"`, contextAt(key, at)) + `}}`
			status, _, out := do(tb, http.MethodPost, rig.url+pathOFREPBulk, body, keyHeader(tenantKey))
			require.Equal(tb, http.StatusOK, status)

			var answer struct {
				Flags []jsontext.Value `json:"flags"`
			}

			require.NoError(tb, jsonv2.Unmarshal(out, &answer, jsonkit.Lenient()))

			for _, raw := range answer.Flags {
				var named struct {
					Key string `json:"key"`
				}

				require.NoError(tb, jsonv2.Unmarshal(raw, &named, jsonkit.Lenient()))

				if named.Key == flag {
					return outcomeOf(tb, raw)
				}
			}

			require.FailNow(tb, "the bulk answer has no such flag", flag)

			return ""
		}},
		{name: "legacy eval", eval: func(tb testing.TB, rig *v2, flag, key string, at time.Time) string {
			tb.Helper()

			body := `{"evaluationContext":{"key":"u","custom":{` + contextAt(key, at) +
				`}},"defaultValue":"sdk-default"}`
			status, _, out := do(tb, http.MethodPost, rig.url+fmt.Sprintf(pathEval, flag), body, keyHeader(tenantKey))
			require.Equal(tb, http.StatusOK, status)

			return outcomeOf(tb, out)
		}},
		{name: nameAllFlags, eval: func(tb testing.TB, rig *v2, flag, key string, at time.Time) string {
			tb.Helper()

			body := `{"evaluationContext":{"key":"u","custom":{` + contextAt(key, at) + `}}}`
			status, _, out := do(tb, http.MethodPost, rig.url+pathAllFlags, body, keyHeader(tenantKey))
			require.Equal(tb, http.StatusOK, status)

			var answer struct {
				Flags map[string]jsontext.Value `json:"flags"`
			}

			require.NoError(tb, jsonv2.Unmarshal(out, &answer, jsonkit.Lenient()))
			require.Contains(tb, answer.Flags, flag)

			return outcomeOf(tb, answer.Flags[flag])
		}},
	}
}

func instantPlus(d time.Duration) time.Time { return clocktest.Instant().Add(d) }

// One flag set file, loaded once and never changed: the value of each flag at each side of each boundary, on every
// endpoint that evaluates, with the time in the request under the name semaphore and under the legacy name
// gofeatureflag. The boundaries are exact to the nanosecond; the relay does not read the clock of the machine.
func TestSchedule_ValuesAcrossTheBoundaries(t *testing.T) {
	t.Parallel()

	const hour = time.Hour

	nano := time.Nanosecond
	start := hour      // S
	finish := 2 * hour // E

	tests := []struct {
		name string
		flag string
		want string
		at   time.Duration
	}{
		{"step: a nanosecond before", flagStep, valueOldScheduled, start - nano},
		{"step: at the date", flagStep, valueNewScheduled, start},
		{"step: a nanosecond after", flagStep, valueNewScheduled, start + nano},
		{"step: long before", flagStep, valueOldScheduled, -1000 * hour},
		{"experimentation: a nanosecond before the start", flagWindow, outcomeDisabled, start - nano},
		{"experimentation: at the start", flagWindow, "on", start},
		{"experimentation: in the middle", flagWindow, "on", start + 30*time.Minute},
		{"experimentation: at the end", flagWindow, "on", finish},
		{"experimentation: a nanosecond after the end", flagWindow, outcomeDisabled, finish + nano},
		{"progressive: before the start", flagRamp, valueOldScheduled, start - nano},
		{"progressive: at the start", flagRamp, valueOldScheduled, start},
		{"progressive: at the end", flagRamp, valueNewScheduled, finish},
		{"progressive: after the end", flagRamp, valueNewScheduled, finish + 100*hour},
		{"a step that was past at load, evaluated now", flagPastStep, valueNewScheduled, 0},
		{"a step that was past at load, evaluated before its date", flagPastStep, valueOldScheduled, -48 * hour},
		{"an ended experimentation", flagEnded, outcomeDisabled, 0},
		{"an ended experimentation, evaluated before its end", flagEnded, "on", -2 * hour},
		{"out of order steps: before both", flagOutOfOrder, valueOldScheduled, start - nano},
		{"out of order steps: the first by date", flagOutOfOrder, "mid", start},
		{"out of order steps: between", flagOutOfOrder, "mid", finish - nano},
		{"out of order steps: both due", flagOutOfOrder, valueNewScheduled, finish},
		{"a flag without time", flagStatic, "a", 100 * hour},
	}

	rig := newV2With(t, &v2Options{flags: scheduleFlags})

	for _, endpoint := range scheduleEndpoints() {
		for _, key := range []string{"semaphore", "gofeatureflag"} {
			for _, tt := range tests {
				t.Run(endpoint.name+" "+key+" "+tt.name, func(t *testing.T) {
					t.Parallel()

					assert.Equal(t, tt.want, endpoint.eval(t, rig, tt.flag, key, instantPlus(tt.at)))
				})
			}
		}
	}
}

// A client that sends no time is evaluated at the clock of the relay, which the tests freeze at the instant I: a date
// equal to I is due (a step) or inside (a window), a date a nanosecond later is not, a date a nanosecond earlier is.
// This is the path of every real client that sends nothing: the switch happens when the clock of the relay passes
// the date. The clock of a test package never moves (it is set once, in TestMain), so the instants are placed at
// each side of it.
func TestSchedule_TheClockOfTheRelayWhenTheClientSendsNoTime(t *testing.T) {
	t.Parallel()

	tests := []struct {
		flag string
		want string
	}{
		{flagStep, valueOldScheduled},
		{flagPastStep, valueNewScheduled},
		{"now-step-flag", valueNewScheduled},
		{"next-nanosecond-step-flag", valueOldScheduled},
		{"previous-nanosecond-step-flag", valueNewScheduled},
		{flagWindow, outcomeDisabled},
		{flagEnded, outcomeDisabled},
		{"window-ends-now-flag", "on"},
		{"window-ended-nanosecond-ago-flag", outcomeDisabled},
		{"window-starts-now-flag", "on"},
		{"window-starts-next-nanosecond-flag", outcomeDisabled},
		{flagRamp, valueOldScheduled},
		{flagStatic, "a"},
	}

	rig := newV2With(t, &v2Options{flags: scheduleFlags})

	for _, endpoint := range scheduleEndpoints() {
		for _, tt := range tests {
			t.Run(endpoint.name+" "+tt.flag, func(t *testing.T) {
				t.Parallel()

				assert.Equal(t, tt.want, endpoint.eval(t, rig, tt.flag, "semaphore", time.Time{}))
			})
		}
	}
}

// The bulk ETag follows the values: it changes when a value changes, the old tag then gets 200 with the new body, a
// tag that is still right gets 304, and a flag with a date is evaluated for every request, never answered from a tag
// that was computed before (the relay counts a bulk evaluation for each such request, 304 or not).
func TestSchedule_BulkETagFollowsTheValues(t *testing.T) {
	t.Parallel()

	const list = `"semaphore":{"flagList":["step-flag","window-flag","ramp-flag","static-flag"]`

	bodyAt := func(at time.Duration) string {
		return `{"context":{"targetingKey":"u",` + list + `,"currentDateTime":"` +
			instantPlus(at).Format(time.RFC3339Nano) + `"}}}`
	}

	rig := newV2With(t, &v2Options{flags: scheduleFlags})

	const start = time.Hour

	beforeBody := bodyAt(start - time.Nanosecond)
	afterBody := bodyAt(start)

	status, header, before := bulkPost(t, rig, tenantKey, beforeBody, "")
	require.Equal(t, http.StatusOK, status)

	tagBefore := header.Get("ETag")
	require.NotEmpty(t, tagBefore)

	count := bulkCount(t, rig)

	// nothing changed: the tag is right, 304, and the flags were evaluated for it all the same
	status, header, again := bulkPost(t, rig, tenantKey, beforeBody, tagBefore)
	assert.Equal(t, http.StatusNotModified, status)
	assert.Empty(t, again)
	assert.Equal(t, tagBefore, header.Get("ETag"))

	count++
	assert.InDelta(t, count, bulkCount(t, rig), 0, "a flag with a date is evaluated for a request that holds its tag")

	// the date passes: the old tag gets 200 and the new body, with another tag
	status, header, after := bulkPost(t, rig, tenantKey, afterBody, tagBefore)
	require.Equal(t, http.StatusOK, status)

	tagAfter := header.Get("ETag")
	assert.NotEmpty(t, tagAfter)
	assert.NotEqual(t, tagBefore, tagAfter, "the tag changes with the values")
	assert.NotEqual(t, before, after)
	assert.Contains(t, before, `"key":"step-flag","value":"old"`)
	assert.Contains(t, after, `"key":"step-flag","value":"new"`)
	assert.Contains(t, before, `"key":"window-flag","reason":"DISABLED"`)
	assert.Contains(t, after, `"key":"window-flag","value":"on"`)

	count++
	assert.InDelta(t, count, bulkCount(t, rig), 0, "a request that holds an old tag is evaluated")

	// the new tag is stable: the same time gets 304, and the old time still gets the old answer
	status, _, again = bulkPost(t, rig, tenantKey, afterBody, tagAfter)
	assert.Equal(t, http.StatusNotModified, status)
	assert.Empty(t, again)

	status, _, replay := bulkPost(t, rig, tenantKey, beforeBody, tagAfter)
	assert.Equal(t, http.StatusOK, status, "the tag of the later answer does not match the earlier answer")
	assert.Equal(t, before, replay)

	// a request for flags that have no date is answered from the tag, without an evaluation
	staticBody := `{"context":{"targetingKey":"u","semaphore":{"flagList":["static-flag"]}}}`
	status, header, _ = bulkPost(t, rig, tenantKey, staticBody, "")
	require.Equal(t, http.StatusOK, status)

	count = bulkCount(t, rig)
	status, _, _ = bulkPost(t, rig, tenantKey, staticBody, header.Get("ETag"))
	assert.Equal(t, http.StatusNotModified, status)
	assert.InDelta(t, count, bulkCount(t, rig), 0, "a flag without a date is not evaluated for its 304")
}

// A date that passes tells nobody: the change stream and the change endpoint do not move with time. Today's
// documented behaviour, the same as in GO Feature Flag, is pinned here: a client that streams or polls the change
// hash gets nothing when a date passes, and a polling client reads the new value at its next request. If the owner
// later asks for an event at the date, this is the test to flip.
func TestSchedule_TheChangeStreamAndTheChangeHashDoNotMoveWithTime(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{flags: scheduleFlags})

	first, _ := conditionalGet(t, rig, http.MethodGet, pathChange, "", tenantKey, "")
	require.Equal(t, http.StatusOK, first.status)

	target := "ws" + strings.TrimPrefix(rig.url, "http") + "/stream/v1/ws/flag/change?apiKey=" + tenantKey
	conn, resp, err := (&websocket.Dialer{}).DialContext(t.Context(), target, nil)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	t.Cleanup(func() { assert.NoError(t, conn.Close()) })

	// evaluations on both sides of every date, and a pass of the relay over the same files
	endpoints := scheduleEndpoints()
	for _, at := range []time.Duration{-time.Hour, time.Hour - time.Nanosecond, time.Hour, 3 * time.Hour} {
		for _, endpoint := range endpoints {
			endpoint.eval(t, rig, flagStep, "semaphore", instantPlus(at))
		}
	}

	rig.refreshWithoutChange(t)

	second, _ := conditionalGet(t, rig, http.MethodGet, pathChange, "", tenantKey, first.tag)
	assert.Equal(t, http.StatusNotModified, second.status, "the change hash is the one of the files, not of the time")

	// the first frame of the stream is the change that follows, so no frame came for the time that passed
	rig.flags[flagsObject] = []byte(scheduleFlags + addedFlagYAML)
	rig.publish(t)
	rig.poll(t)

	frames := make(chan string, 1)

	go func() {
		_, message, readErr := conn.ReadMessage()
		if assert.NoError(t, readErr) {
			frames <- string(message)
		}
	}()

	select {
	case frame := <-frames:
		assert.Contains(t, frame, `"added":{"added-flag"`, "the first frame is the change of the files")
		assert.NotContains(t, frame, flagStep)
	case <-time.After(waitBound):
		require.FailNow(t, "the stream sent no frame for the change of the files")
	}
}

// /v1/flag/configuration serves the schedules as they are in the file, so an in-process SDK can evaluate them.
func TestSchedule_FlagConfigurationCarriesTheSchedules(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{flags: scheduleFlags})

	status, _, out := do(t, http.MethodPost, rig.url+pathConfig, `{}`, keyHeader(tenantKey))
	require.Equal(t, http.StatusOK, status)

	var answer struct {
		Flags map[string]struct {
			Experimentation map[string]string `json:"experimentation"`
			DefaultRule     struct {
				ProgressiveRollout map[string]map[string]any `json:"progressiveRollout"`
			} `json:"defaultRule"`
			ScheduledRollout []struct {
				DefaultRule map[string]any `json:"defaultRule"`
				Date        string         `json:"date"`
			} `json:"scheduledRollout"`
		} `json:"flags"`
	}

	require.NoError(t, jsonv2.Unmarshal(out, &answer, jsonkit.Lenient()))

	step := answer.Flags[flagStep].ScheduledRollout
	require.Len(t, step, 1)
	assert.Equal(t, "2025-06-15T13:00:00Z", step[0].Date)
	assert.Equal(t, valueNewScheduled, step[0].DefaultRule["variation"])

	ordered := answer.Flags[flagOutOfOrder].ScheduledRollout
	require.Len(t, ordered, 2)
	assert.Equal(t, "2025-06-15T14:00:00Z", ordered[0].Date, "the steps are in the order of the file")
	assert.Equal(t, "2025-06-15T13:00:00Z", ordered[1].Date)

	assert.Equal(t, map[string]string{"start": "2025-06-15T13:00:00Z", "end": "2025-06-15T14:00:00Z"},
		answer.Flags[flagWindow].Experimentation)

	ramp := answer.Flags[flagRamp].DefaultRule.ProgressiveRollout
	assert.Equal(t, "2025-06-15T13:00:00Z", ramp["initial"]["date"])
	assert.Equal(t, "2025-06-15T14:00:00Z", ramp["end"]["date"])
	assert.InDelta(t, 100, ramp["end"]["percentage"], 0)
}

// A server that does not allow the context date (the default) evaluates at its own clock whatever time the request
// holds, under the name semaphore and under the legacy name gofeatureflag: a client cannot open a scheduled rollout
// early or bring back an ended experimentation. The answer to a request with a far date is the answer to a request
// with none.
func TestSchedule_ClientDateIsIgnoredByDefault(t *testing.T) {
	t.Parallel()

	tests := []struct {
		flag string
		want string
	}{
		{flagStep, valueOldScheduled},
		{flagRamp, valueOldScheduled},
		{flagWindow, outcomeDisabled},
		{flagEnded, outcomeDisabled},
		{flagStatic, "a"},
	}

	rig := newV2With(t, &v2Options{flags: scheduleFlags, serverClock: true})

	for _, endpoint := range scheduleEndpoints() {
		for _, key := range []string{"semaphore", "gofeatureflag"} {
			for _, tt := range tests {
				t.Run(endpoint.name+" "+key+" "+tt.flag, func(t *testing.T) {
					t.Parallel()

					assert.Equal(t, tt.want, endpoint.eval(t, rig, tt.flag, key, instantPlus(1000*time.Hour)))
				})
			}
		}
	}
}
