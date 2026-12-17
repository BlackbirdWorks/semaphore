package cache_test

import (
	"bytes"
	jsonv2 "encoding/json/v2"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/cache"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	flagOne = "flag-1"
	hacked  = "hacked"
)

// Test_AllFlags_ReturnsDetachedFlags checks that the flags returned by the public snapshot
// (AllFlags, which feeds GetFlagsFromCache and the notifier diff) are copies: mutating them must
// not change what the cache serves to the evaluations or to the next snapshot.
func Test_AllFlags_ReturnsDetachedFlags(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want   any
		mutate func(f *flagdef.InternalFlag)
		read   func(f flagdef.Flag) any
		name   string
	}{
		{
			name: "disable the flag in the snapshot",
			mutate: func(f *flagdef.InternalFlag) {
				d := true
				f.Disable = &d
			},
			read: func(f flagdef.Flag) any { return f.IsDisable() },
			want: false,
		},
		{
			name: "change the version in the snapshot",
			mutate: func(f *flagdef.InternalFlag) {
				v := hacked
				f.Version = &v
			},
			read: func(f flagdef.Flag) any { return f.GetVersion() },
			want: "",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mgr := cache.New(nil, "", slog.New(slog.DiscardHandler))
			mgr.UpdateCache(t.Context(), benchFlagsMap(t, 3), false)

			snap, err := mgr.AllFlags()
			require.NoError(t, err)

			f, ok := snap[flagOne].(*flagdef.InternalFlag)
			require.True(t, ok)
			tt.mutate(f)
			delete(snap, "flag-2")

			live, err := mgr.GetFlag(flagOne)
			require.NoError(t, err)
			assert.Equal(t, tt.want, tt.read(live))

			again, err := mgr.AllFlags()
			require.NoError(t, err)
			assert.Len(t, again, 3)
			assert.Equal(t, tt.want, tt.read(again[flagOne]))
		})
	}
}

// disableAll disables every flag of the snapshot, which the caller may change.
func disableAll(t *testing.T, snap map[string]flagdef.Flag) {
	t.Helper()

	for _, f := range snap {
		d := true
		if iflag, ok := f.(*flagdef.InternalFlag); assert.True(t, ok) {
			iflag.Disable = &d
		}
	}
}

// Test_AllFlags_HeldSnapshotWhileUpdating holds snapshots and mutates them while the cache is
// replaced concurrently (meant to run with -race).
func Test_AllFlags_HeldSnapshotWhileUpdating(t *testing.T) {
	t.Parallel()

	mgr := cache.New(nil, "", slog.New(slog.DiscardHandler))
	flags := benchFlagsMap(t, 5)
	mgr.UpdateCache(t.Context(), flags, false)

	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 200 {
				snap, err := mgr.AllFlags()
				if err != nil {
					return
				}

				disableAll(t, snap)

				live, getFlagErr := mgr.GetFlag(flagOne)
				if getFlagErr == nil {
					_ = live.IsDisable()
				}
			}
		})
	}

	for range 50 {
		mgr.UpdateCache(t.Context(), flags, false)
	}

	wg.Wait()

	live, err := mgr.GetFlag(flagOne)
	require.NoError(t, err)
	assert.False(t, live.IsDisable())
}

const nestedFlagYAML = `nested:
  variations:
    A: {k: [1, 2, {deep: x}]}
    B: {k: []}
  metadata:
    owner: {team: [a, b]}
  targeting:
    - name: r1
      query: key eq "u"
      variation: A
      percentage: {A: 60, B: 40}
      progressiveRollout:
        initial: {variation: A, percentage: 0, date: 2021-01-01T00:00:00Z}
        end: {variation: B, percentage: 100, date: 2022-01-01T00:00:00Z}
  defaultRule:
    percentage: {A: 50, B: 50}
  experimentation:
    start: 2021-01-01T00:00:00Z
    end: 2022-01-01T00:00:00Z
  scheduledRollout:
    - date: 2021-06-01T00:00:00Z
      variations: {A: {k: [9]}, B: {k: []}}
      metadata: {owner: {team: [c]}}
`

// Test_AllFlags_ReturnsDeepCopies checks that the nested data of the flags of the public snapshot
// (variations, rules, metadata, rollouts) is not shared with the live flags.
func Test_AllFlags_ReturnsDeepCopies(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mutate func(t *testing.T, f *flagdef.InternalFlag)
		name   string
		// wantLiveChanged is whether the live flag changed after the snapshot was mutated
		wantLiveChanged bool
	}{
		{name: "variation value", wantLiveChanged: false, mutate: func(t *testing.T, f *flagdef.InternalFlag) {
			t.Helper()

			v := *(*f.Variations)["A"]
			m, ok := v.(map[string]any)
			require.True(t, ok)
			kSlice, ok := m["k"].([]any)
			require.True(t, ok)
			nested, ok := kSlice[2].(map[string]any)
			require.True(t, ok)

			nested["deep"] = hacked
			kSlice[0] = hacked
		}},
		{name: "variation replaced", wantLiveChanged: false, mutate: func(_ *testing.T, f *flagdef.InternalFlag) {
			x := any(hacked)
			*(*f.Variations)["B"] = x
			(*f.Variations)["C"] = &x
		}},
		{name: "metadata", wantLiveChanged: false, mutate: func(t *testing.T, f *flagdef.InternalFlag) {
			t.Helper()

			owner, ok := (*f.Metadata)["owner"].(map[string]any)
			require.True(t, ok)
			team, ok := owner["team"].([]any)
			require.True(t, ok)

			team[0] = hacked
		}},
		{name: "targeting rule", wantLiveChanged: false, mutate: func(_ *testing.T, f *flagdef.InternalFlag) {
			r := &(*f.Rules)[0]
			*r.Query = hacked
			*r.VariationResult = hacked
			(*r.Percentages)["A"] = 1
			*r.ProgressiveRollout.End.Percentage = 5
			*r.ProgressiveRollout.End.Variation = hacked
			*r.Name = hacked
		}},
		{
			name:            "default rule",
			wantLiveChanged: false,
			mutate:          func(_ *testing.T, f *flagdef.InternalFlag) { (*f.DefaultRule.Percentages)["A"] = 99 },
		},
		{
			name:            "experimentation",
			wantLiveChanged: false,
			mutate: func(_ *testing.T, f *flagdef.InternalFlag) {
				*f.Experimentation.Start = flagspec.UTCOf(f.Experimentation.End.Add(1))
			},
		},
		{name: "scheduled rollout", wantLiveChanged: false, mutate: func(t *testing.T, f *flagdef.InternalFlag) {
			t.Helper()

			step := &(*f.Scheduled)[0]
			owner, ok := (*step.Metadata)["owner"].(map[string]any)
			require.True(t, ok)
			team, ok := owner["team"].([]any)
			require.True(t, ok)

			team[0] = hacked
			(*step.Variations)["A"] = nil
			*step.Date = flagspec.UTCOf(step.Date.Add(1))
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var flags map[string]dto.DTO
			require.NoError(t, yaml.Unmarshal([]byte(nestedFlagYAML), &flags))

			mgr := cache.New(nil, "", slog.New(slog.DiscardHandler))
			mgr.UpdateCache(t.Context(), flags, false)
			live, err := mgr.GetFlag(fixtures.NestedKey)
			require.NoError(t, err)
			before, err := jsonv2.Marshal(live, jsonkit.Wire())
			require.NoError(t, err)

			snap, err := mgr.AllFlags()
			require.NoError(t, err)

			iflag, ok := snap[fixtures.NestedKey].(*flagdef.InternalFlag)
			require.True(t, ok)
			tt.mutate(t, iflag)

			live, err = mgr.GetFlag(fixtures.NestedKey)
			require.NoError(t, err)
			after, err := jsonv2.Marshal(live, jsonkit.Wire())
			require.NoError(t, err)
			assert.Equal(
				t,
				tt.wantLiveChanged,
				!bytes.Equal(before, after),
				"the live flag is not changed through the snapshot",
			)
		})
	}
}

// Test_AllFlagsReadOnly_ReturnsTheLiveFlags checks that the copy-free accessor serves the flags of the cache
// (same pointers as the evaluation lookup) and fails before the initialisation.
func Test_AllFlagsReadOnly_ReturnsTheLiveFlags(t *testing.T) {
	t.Parallel()

	mgr := cache.New(nil, "", slog.New(slog.DiscardHandler))
	mgr.Close()
	_, err := mgr.AllFlagsReadOnly()
	require.Error(t, err)

	mgr = cache.New(nil, "", slog.New(slog.DiscardHandler))
	mgr.UpdateCache(t.Context(), benchFlagsMap(t, 3), false)
	shared, err := mgr.AllFlagsReadOnly()
	require.NoError(t, err)
	require.Len(t, shared, 3)

	live, err := mgr.GetFlag(flagOne)
	require.NoError(t, err)
	assert.Same(t, live, shared[flagOne])
}

// Test_EachFlag_WalksTheLiveFlagsAndGivesOutNoMap checks that the sequence serves the flags of the cache (same pointers
// as the evaluation lookup), that its caller holds no map to change (two walks see the same keys), and that it fails before the initialisation.
func Test_EachFlag_WalksTheLiveFlagsAndGivesOutNoMap(t *testing.T) {
	t.Parallel()

	mgr := cache.New(nil, "", slog.New(slog.DiscardHandler))
	mgr.Close()
	_, _, err := mgr.EachFlag()
	require.Error(t, err)

	mgr = cache.New(nil, "", slog.New(slog.DiscardHandler))
	mgr.UpdateCache(t.Context(), benchFlagsMap(t, 3), false)

	flags, count, err := mgr.EachFlag()
	require.NoError(t, err)
	assert.Equal(t, 3, count)

	live, err := mgr.GetFlag(flagOne)
	require.NoError(t, err)

	seen := map[string]*flagdef.InternalFlag{}

	for key, flag := range flags {
		seen[key] = flag
	}

	require.Len(t, seen, 3)
	assert.Same(t, live, seen[flagOne])

	again, againCount, err := mgr.EachFlag()
	require.NoError(t, err)
	assert.Equal(t, 3, againCount)

	keys := make([]string, 0, againCount)
	for key := range again {
		keys = append(keys, key)
	}

	assert.ElementsMatch(t, slices.Collect(maps.Keys(seen)), keys)
}
