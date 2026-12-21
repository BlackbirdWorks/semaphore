package flagstate_test

import (
	"encoding/json/jsontext"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

type streamSink struct{ data []byte }

// streamed writes the states, in ascending key order, as the writer does.
func streamed(t *testing.T, keys []string, states map[string]*flagstate.FlagState) string {
	t.Helper()

	out := new(streamSink)
	enc := jsontext.NewEncoder(out,
		jsontext.EscapeForHTML(true), jsontext.EscapeForJS(true), jsontext.AllowInvalidUTF8(true),
		jsontext.AllowDuplicateNames(true), jsontext.PreserveRawStrings(true))
	w := flagstate.NewAllFlagsWriter(enc)

	for _, key := range keys {
		w.Add(key, states[key])
	}

	require.NoError(t, w.End())

	return strings.TrimSuffix(out.String(), "\n")
}

func (s *streamSink) Write(p []byte) (int, error) {
	s.data = append(s.data, p...)

	return len(p), nil
}

func (s *streamSink) String() string { return string(s.data) }

func TestAllFlagsWriter(t *testing.T) {
	t.Parallel()

	state := func(mutate func(*flagstate.FlagState)) *flagstate.FlagState {
		entry := &flagstate.FlagState{
			Value: nil, Timestamp: 0, VariationType: "", TrackEvents: false, Failed: false, ErrorCode: "",
			ErrorDetails: "", Reason: "STATIC", SegmentStatus: segment.StatusNone, Metadata: nil,
		}
		mutate(entry)

		return entry
	}

	failed := state(func(entry *flagstate.FlagState) {
		entry.Failed, entry.ErrorCode, entry.ErrorDetails, entry.Reason = true, "FLAG_NOT_FOUND", "gone", "ERROR"
	})
	stale := state(func(entry *flagstate.FlagState) {
		entry.Value, entry.VariationType, entry.SegmentStatus = "x", "v", segment.StatusStale
		entry.Metadata = map[string]any{"a": 1, "b": map[string]any{"c": []any{1, "2"}}}
	})
	plain := state(func(entry *flagstate.FlagState) {
		entry.Value, entry.Timestamp, entry.VariationType = 0.5, 1700000000, "on"
		entry.TrackEvents, entry.Reason = true, "MATCH"
		entry.Metadata = map[string]any{"squad": "platform", "ratio": 1.0}
	})
	object := state(func(entry *flagstate.FlagState) { entry.Value = map[string]any{"k": []any{1, 2.5}} })

	tests := []struct {
		states map[string]*flagstate.FlagState
		name   string
	}{
		{name: "no flag", states: map[string]*flagstate.FlagState{}},
		{name: "one flag", states: map[string]*flagstate.FlagState{"a": plain}},
		{name: "a failed flag makes it invalid", states: map[string]*flagstate.FlagState{"a": plain, "b": failed}},
		{name: "segment status in the metadata", states: map[string]*flagstate.FlagState{"s": stale, "o": object}},
		{
			name: "escapes and order",
			states: map[string]*flagstate.FlagState{
				"é<&>": plain, "B": object, "a": stale, "a-b": failed, "z": plain,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			all := flagstate.NewAllFlagsSized(len(tt.states))
			keys := make([]string, 0, len(tt.states))

			for key, state := range tt.states {
				all.AddFlag(key, state)

				keys = append(keys, key)
			}

			// ascending key order, as the evaluator hands them over
			for i := range keys {
				for j := i + 1; j < len(keys); j++ {
					if keys[j] < keys[i] {
						keys[i], keys[j] = keys[j], keys[i]
					}
				}
			}

			want, err := jsonkit.Marshal(all)
			require.NoError(t, err)

			assert.Equal(t, string(want), streamed(t, keys, tt.states), fmt.Sprint(keys))
		})
	}
}
