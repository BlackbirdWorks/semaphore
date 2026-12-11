package corehttp_test

import (
	jsonv2 "encoding/json/v2"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// stampedFlags is the part of the version 1 all flags answer that holds the instant of each state.
type stampedFlags struct {
	Flags map[string]struct {
		Timestamp int64 `json:"timestamp"`
	} `json:"flags"`
}

// The timestamp of every state of version 1 all flags is the instant of the request, in Unix seconds, read from the
// clock of the process: not the instant that the flag set was loaded (the store dates the load one second later than
// the clock here, so a state that took the date of its set would show it) and not a fixed value. The clock is moved
// between the requests, so a state that kept the first answer's instant is seen.
func TestStatesWire_TimestampIsTheRequestInstant(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, ctl *clocktest.Control) {
		t.Helper()

		rig := newV2With(t, &v2Options{flags: richFlagsYAML, raw: true})
		ends := newEndpoints(corehttp.NewAdapter(rig.source))
		// the flag with a null value is not part of the answer
		names := slices.DeleteFunc(flagNames(richFlagsYAML), func(name string) bool { return name == "null-flag" })

		require.NotEmpty(t, names)

		steps := []struct {
			want time.Time
			name string
			step time.Duration
		}{
			{name: "at the pinned instant", step: 0, want: clocktest.Instant()},
			{name: "a minute later", step: time.Minute, want: clocktest.Instant().Add(time.Minute)},
			{name: "a day and a second later", step: 24*time.Hour + time.Second, want: clocktest.Instant().Add(
				time.Minute + 24*time.Hour + time.Second)},
			{name: "a step back of two days", step: -48 * time.Hour, want: clocktest.Instant().Add(
				time.Minute + 24*time.Hour + time.Second - 48*time.Hour)},
		}

		user := evalContext{key: statesUser, tier: tierVIP}

		for _, tt := range steps {
			ctl.StepWall(tt.step)

			rec := httptest.NewRecorder()
			require.NoError(t, ends.all.Handler(rec, postBody(t, pathAllFlags, user.v1(nil))))

			var got stampedFlags

			require.NoError(t, jsonv2.Unmarshal(rec.Body.Bytes(), &got, jsonkit.Lenient()), tt.name)

			stamps := map[string]int64{}
			wantStamps := map[string]int64{}

			for _, name := range names {
				wantStamps[name] = tt.want.Unix()
			}

			for name, state := range got.Flags {
				stamps[name] = state.Timestamp
			}

			assert.Equal(t, wantStamps, stamps, tt.name)
		}
	})
}
