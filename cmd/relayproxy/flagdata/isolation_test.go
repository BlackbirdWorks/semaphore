package flagdata_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
)

func twoSetBody(apiKey, flagKey string) string {
	return "apiKeys: [" + apiKey + "]\nflags:\n  - {key: flags/" + flagKey + ".yaml}\n"
}

// TestConsumer_Handle_AProblemStaysInItsFlagSet: whatever goes wrong with flag set A after it served, flag set B of the
// same source takes a change in the same pass, the generation moves for the content of B only, and the relay stays
// ready.
func TestConsumer_Handle_AProblemStaysInItsFlagSet(t *testing.T) {
	t.Parallel()

	const setFileA, setFileB = "sets/a.yaml", "sets/b.yaml"

	aBytes := []byte(twoSetBody("ka", "a"))

	tests := []struct {
		name  string
		event flagsource.Event
	}{
		{
			name: "the flag set file cannot be read now, after it was read once",
			event: flagsource.Event{
				Kind:   flagsource.KindUnreadable,
				Set:    ref(setFileA),
				Reason: flagsource.ReasonUnavailable,
				Detail: "down",
			},
		},
		{
			name:  "the flag set file is not a flag set file",
			event: setEvent(setFileA, "not: [a flag set", nil),
		},
		{
			name: "a flag file is missing",
			event: flagsource.Event{
				Kind:   flagsource.KindUnreadable,
				Set:    ref(setFileA),
				Reason: flagsource.ReasonNotFound,
				Detail: detailGone,
				Bytes:  aBytes,
			},
		},
		{
			name:  "a flag file is invalid",
			event: setEvent(setFileA, string(aBytes), map[string]string{fileA: "not: [a flag"}),
		},
		{
			name: "a flag file is on a connection that is down",
			event: flagsource.Event{
				Kind:   flagsource.KindUnreadable,
				Set:    ref(setFileA),
				Reason: flagsource.ReasonUnavailable,
				Detail: "down",
				Bytes:  aBytes,
			},
		},
		{
			name: "the flag set file is over its own limits",
			event: flagsource.Event{
				Kind:   flagsource.KindUnreadable,
				Set:    ref(setFileA),
				Reason: flagsource.ReasonUnresolved,
				Detail: "too many",
				Bytes:  aBytes,
			},
		},
		{
			name:  "the flag set file lost a claim contest",
			event: setEvent(setFileA, twoSetBody("kb", "a"), map[string]string{fileA: flagFile(7)}),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newRig(t)
			rig.feed(
				setEvent(setFileA, string(aBytes), map[string]string{fileA: flagFile(1)}),
				setEvent(setFileB, twoSetBody("kb", "b"), map[string]string{fileB: flagFile(2)}),
				pass(setFileA, setFileB),
			)

			before := rig.cons.Status()
			require.True(t, before.Ready)
			require.Equal(t, 2, before.FlagSets)

			rig.feed(
				tt.event,
				setEvent(setFileB, twoSetBody("kb", "b"), map[string]string{fileB: flagFile(9)}),
				pass(setFileA, setFileB),
			)

			after := rig.cons.Status()
			assert.True(t, after.Ready)
			assert.Equal(t, before.Generation+1, after.Generation, "one generation, for B")
			assert.Equal(t, 2, after.FlagSets, "A keeps serving its last good version")

			last := rig.rec.all()[len(rig.rec.all())-1]
			served := make([]string, 0, len(last.Objects))

			for _, obj := range last.Objects {
				served = append(served, string(obj.Bytes))
			}

			joined := strings.Join(served, "\x00")
			assert.Contains(t, joined, flagFile(9), "B took its change")
			assert.Contains(t, joined, flagFile(1), "A is as it was")
			assert.NotContains(t, joined, flagFile(2), "the old content of B is gone")
			assert.NotContains(t, joined, flagFile(7), "the file that lost a claim is not served")
		})
	}
}
