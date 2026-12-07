package flagstate_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

func TestAllFlags(t *testing.T) {
	t.Parallel()

	afs := flagstate.NewAllFlags()
	assert.NotNil(t, afs.GetFlags())
	assert.Empty(t, afs.GetFlags())
	assert.True(t, afs.IsValid())

	state1 := flagstate.FlagState{
		Value:         20,
		Timestamp:     time.Date(2022, 8, 1, 0, 0, 10, 0, time.UTC).Unix(),
		VariationType: "var_a",
		TrackEvents:   false,
		Failed:        false,
		Reason:        flagdef.ReasonStatic,
		ErrorCode:     "",
		ErrorDetails:  "",
		Metadata:      nil,
		SegmentStatus: 0,
	}
	afs.AddFlag(fixtures.UserKeyMy, &state1)
	assert.Len(t, afs.GetFlags(), 1)
	assert.True(t, afs.IsValid())

	fs2 := flagstate.FlagState{
		Value:         20,
		Timestamp:     time.Date(2022, 8, 1, 0, 0, 10, 0, time.UTC).Unix(),
		VariationType: "var_a",
		TrackEvents:   false,
		Failed:        true,
		ErrorCode:     flagdef.ErrorCodeTargetingKeyMissing,
		ErrorDetails:  "The targeting key is missing",
		Reason:        flagdef.ReasonError,
		Metadata:      nil,
		SegmentStatus: 0,
	}
	afs.AddFlag("my-key-2", &fs2)
	assert.Len(t, afs.GetFlags(), 2)
	assert.False(t, afs.IsValid())

	want := "{\"flags\":{\"my-key\":{\"value\":20,\"timestamp\":1659312010,\"variationType\":\"var_a\",\"trackEvents" +
		"\":false,\"errorCode\":\"\",\"reason\":\"STATIC\"},\"my-key-2\":{\"value\":20,\"timestamp\":1659312010,\"varia" +
		"tionType\":\"var_a\",\"trackEvents\":false,\"errorCode\":\"TARGETING_KEY_MISSING\",\"errorDetails\":\"The targ" +
		"eting key is missing\",\"reason\":\"ERROR\"}},\"valid\":false}\n"
	got, err := afs.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, want, string(got))
}

// AddFlag keeps its own copy of the state, for a value that was told its size and for one that was not (it makes new
// blocks as it grows): every state stays as it was added, the caller's copy is not shared, and a key that is added
// again takes the new state.
func TestAllFlags_AddFlagKeepsACopy(t *testing.T) {
	t.Parallel()

	const count = 50

	tests := []struct {
		all  flagstate.AllFlags
		name string
	}{
		{name: "not told its size", all: flagstate.NewAllFlags()},
		{name: "told too small a size", all: flagstate.NewAllFlagsSized(3)},
		{name: "told its size", all: flagstate.NewAllFlagsSized(count)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			all := tt.all

			var state flagstate.FlagState

			for i := range count {
				state.Value = i
				state.Timestamp = int64(i)
				all.AddFlag(string(rune('A'+i)), &state)
			}

			state.Value = "changed after the adds"

			require.Len(t, all.GetFlags(), count)

			for i := range count {
				got := all.GetFlags()[string(rune('A'+i))]
				require.NotNil(t, got)
				assert.Equal(t, i, got.Value)
				assert.Equal(t, int64(i), got.Timestamp)
			}

			var again flagstate.FlagState

			again.Value = "again"
			all.AddFlag("A", &again)

			assert.Len(t, all.GetFlags(), count)
			assert.Equal(t, "again", all.GetFlags()["A"].Value)
			assert.Equal(t, 1, all.GetFlags()["B"].Value)
		})
	}
}

// A copy of an AllFlags is the same set, never half of it: flags added through two copies each keep their own state
// and both copies see both flags, whatever the size the value was made for.
func TestAllFlags_CopiesShareOneSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		all  flagstate.AllFlags
		name string
	}{
		{name: "not told its size", all: flagstate.NewAllFlags()},
		{name: "room for the three flags", all: flagstate.NewAllFlagsSized(3)},
		{name: "full after the first flag", all: flagstate.NewAllFlagsSized(1)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			first := tt.all
			first.AddFlag("x", stateOf("x"))

			second := first
			first.AddFlag("y", stateOf("y"))
			second.AddFlag("z", stateOf("z"))

			for _, all := range []*flagstate.AllFlags{&first, &second} {
				require.Len(t, all.GetFlags(), 3)
				assert.Equal(t, "x", all.GetFlags()["x"].Value)
				assert.Equal(t, "y", all.GetFlags()["y"].Value)
				assert.Equal(t, "z", all.GetFlags()["z"].Value)
			}
		})
	}
}

// The zero value is an empty, invalid answer: it has no flags and says so.
func TestAllFlags_ZeroValue(t *testing.T) {
	t.Parallel()

	var all flagstate.AllFlags

	assert.Nil(t, all.GetFlags())
	assert.False(t, all.IsValid())
}

func stateOf(value string) *flagstate.FlagState {
	var state flagstate.FlagState

	state.Value = value

	return &state
}

func TestAllFlags_MarshalWireLine(t *testing.T) {
	t.Parallel()

	stored, err := flagstate.EncodeValue(map[string]any{"z": 1, "html": "<&>", "js": "\u2028"})
	require.NoError(t, err)

	tests := []struct {
		build   func() flagstate.AllFlags
		name    string
		wantErr bool
	}{
		{
			name:  "zero invalid",
			build: func() flagstate.AllFlags { return flagstate.AllFlags{} },
		},
		{
			name:  "empty valid",
			build: flagstate.NewAllFlags,
		},
		{
			name: "mixed plain, stored, metadata, errorDetails, segmentStatus",
			build: func() flagstate.AllFlags {
				all := flagstate.NewAllFlagsSized(3)
				all.AddFlag("b-flag", &flagstate.FlagState{
					Value:         stored,
					Timestamp:     1700000001,
					VariationType: "v1",
					TrackEvents:   true,
					Failed:        false,
					ErrorCode:     "",
					ErrorDetails:  "",
					Reason:        flagdef.ReasonTargetingMatch,
					Metadata:      map[string]any{"b": true, "a": 1},
					SegmentStatus: segment.StatusStale,
				})
				all.AddFlag("a-flag", &flagstate.FlagState{
					Value:         "<ok>",
					Timestamp:     1700000002,
					VariationType: "v2",
					TrackEvents:   false,
					Failed:        true,
					ErrorCode:     flagdef.ErrorCodeGeneral,
					ErrorDetails:  "bad\nline",
					Reason:        flagdef.ReasonError,
					Metadata:      nil,
					SegmentStatus: segment.StatusHealthy,
				})
				all.AddFlag("c-flag", &flagstate.FlagState{
					Value:         nil,
					Timestamp:     0,
					VariationType: "SdkDefault",
					TrackEvents:   false,
					Failed:        false,
					ErrorCode:     "",
					ErrorDetails:  "",
					Reason:        flagdef.ReasonDisabled,
					Metadata:      nil,
					SegmentStatus: segment.StatusHealthy,
				})

				return all
			},
		},
		{
			name: "unheld encoded value fails",
			build: func() flagstate.AllFlags {
				all := flagstate.NewAllFlagsSized(1)
				all.AddFlag("bad", &flagstate.FlagState{
					Value:         flagstate.EncodedValue{},
					Timestamp:     0,
					VariationType: "",
					TrackEvents:   false,
					Failed:        false,
					ErrorCode:     "",
					ErrorDetails:  "",
					Reason:        "",
					Metadata:      nil,
					SegmentStatus: segment.StatusHealthy,
				})

				return all
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			all := tt.build()
			want, wantErr := jsonkit.MarshalWireLine(all)
			got, gotErr := all.MarshalWireLine()

			if tt.wantErr {
				require.Error(t, wantErr)
				require.Error(t, gotErr)

				return
			}

			require.NoError(t, wantErr)
			require.NoError(t, gotErr)
			assert.Equal(t, string(want), string(got))
		})
	}
}
