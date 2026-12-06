package flagstate_test

import (
	jsonv2 "encoding/json/v2"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	itsOwn    = "its-own"
	statusKey = flagstate.MetadataSegmentStatus
)

func TestMetadataWithStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		input     map[string]any
		wantInput map[string]any // the input map after the call: never changed, the status goes into a copy
		wantSent  map[string]any
		name      string
		status    segment.Status
	}{
		{
			name: "none", input: map[string]any{"a": 1}, status: segment.StatusNone,
			wantInput: map[string]any{"a": 1}, wantSent: map[string]any{"a": 1},
		},
		{
			name: "healthy", input: map[string]any{"a": 1}, status: segment.StatusHealthy,
			wantInput: map[string]any{"a": 1}, wantSent: map[string]any{"a": 1},
		},
		{
			name: "store error, over a key of the same name", input: map[string]any{statusKey: itsOwn, "a": 1},
			status:    segment.StatusStoreError,
			wantInput: map[string]any{statusKey: itsOwn, "a": 1},
			wantSent:  map[string]any{statusKey: "STORE_ERROR", "a": 1},
		},
		{
			name: "stale, no metadata", status: segment.StatusStale,
			wantSent: map[string]any{statusKey: "STALE"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			state := flagstate.FlagState{
				Metadata:      tt.input,
				SegmentStatus: tt.status,
				Value:         nil,
				Timestamp:     0,
				VariationType: "",
				TrackEvents:   false,
				Failed:        false,
				ErrorCode:     "",
				ErrorDetails:  "",
				Reason:        "",
			}

			got := state.MetadataWithStatus()

			assert.Equal(t, tt.wantSent, got)
			assert.Equal(t, tt.wantInput, tt.input, "the map of the evaluation after the call")

			if tt.input != nil {
				samePointer := reflect.ValueOf(tt.input).Pointer() == reflect.ValueOf(got).Pointer()
				assert.Equal(t, !tt.status.Reported(), samePointer,
					"a map that gets the status is a copy, any other is returned as it is")
			}
		})
	}
}

func TestAllFlagsSendsTheStatusWithoutChangingTheMapOfTheEvaluation(t *testing.T) {
	t.Parallel()

	own := map[string]any{"a": 1}
	all := flagstate.NewAllFlags()
	all.AddFlag("f", &flagstate.FlagState{
		Metadata:      own,
		SegmentStatus: segment.StatusNotConfigured,
		Value:         nil,
		Timestamp:     0,
		VariationType: "",
		TrackEvents:   false,
		Failed:        false,
		ErrorCode:     "",
		ErrorDetails:  "",
		Reason:        "",
	})

	data, err := jsonv2.Marshal(all, jsonkit.Wire())
	require.NoError(t, err)
	assert.Contains(t, string(data), `"semaphore_segmentStatus":"NOT_CONFIGURED"`)
	assert.Equal(
		t,
		map[string]any{"a": 1},
		own,
		"the map of the evaluation is not changed",
	)
}
