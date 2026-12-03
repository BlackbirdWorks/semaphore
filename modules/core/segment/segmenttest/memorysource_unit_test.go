package segmenttest_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

var errBoom = errors.New("boom")

const (
	segAlpha = "alpha"
	segGhost = "ghost"
)

func TestMemorySourceVersions(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	src := segmenttest.NewMemorySource(map[string][]string{segAlpha: {"a"}})

	first, err := src.Version(ctx, segAlpha)
	require.NoError(t, err)

	absent, err := src.Version(ctx, segGhost)
	require.NoError(t, err)
	assert.Equal(t, segment.AbsentVersion, absent)

	src.PinVersion(segAlpha, "pinned")

	pinned, err := src.Version(ctx, segAlpha)
	require.NoError(t, err)
	assert.Equal(t, "pinned", pinned)

	src.PinVersion(segAlpha, "")

	unpinned, err := src.Version(ctx, segAlpha)
	require.NoError(t, err)
	assert.Equal(t, "2", unpinned, "unpinned: a fresh counter version")

	src.Delete(segAlpha)

	deleted, err := src.Version(ctx, segAlpha)
	require.NoError(t, err)
	assert.Equal(t, segment.AbsentVersion, deleted)
	assert.NotEqual(t, first, deleted)
	assert.Equal(t, 5, src.Calls(segmenttest.OpVersion), "every call is counted")
}

func TestMemorySourceFailuresAndHook(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	src := segmenttest.NewMemorySource(map[string][]string{segAlpha: {"a", "b", "c"}})

	src.Fail(segmenttest.OpMembers, errBoom)

	_, err := collect(src)
	require.ErrorIs(t, err, errBoom)

	src.Fail(segmenttest.OpMembers, nil)

	var seen []int

	src.SetMembersHook(func(name string, yielded int) {
		assert.Equal(t, segAlpha, name)

		seen = append(seen, yielded)
	})
	src.FailMembersAfter(2, errBoom)

	got, err := collect(src)
	require.ErrorIs(t, err, errBoom)
	assert.Len(t, got, 2, "two members before the failure")
	assert.Equal(t, []int{0, 1, 2}, seen)

	src.FailMembersAfter(-1, nil)

	all, err := collect(src)
	require.NoError(t, err)
	assert.Len(t, all, 3)

	src.Fail(segmenttest.OpContains, errBoom)
	require.ErrorIs(t, src.Contains(ctx, nil), errBoom)
	assert.Equal(t, 1, src.Calls(segmenttest.OpContains))
}

func collect(src *segmenttest.MemorySource) ([]string, error) {
	var ids []string

	for id, err := range src.Members(context.Background(), segAlpha) {
		if err != nil {
			return ids, err
		}

		ids = append(ids, id)
	}

	return ids, nil
}

func TestMemorySourceLookupAndExists(t *testing.T) {
	t.Parallel()

	src := segmenttest.NewMemorySource(map[string][]string{segAlpha: {"a"}})
	lookups := []segment.Lookup{
		{Segment: segAlpha, ID: "a"},
		{Segment: segAlpha, ID: "z"},
		{Segment: segGhost, ID: "a"},
	}

	require.NoError(t, src.Contains(context.Background(), lookups))
	assert.Equal(t, []segment.State{segment.Member, segment.NotMember, segment.NotMember},
		[]segment.State{lookups[0].State, lookups[1].State, lookups[2].State}, "a missing segment has no member")

	src.SetMissing(segment.MissingUnknown)

	again := []segment.Lookup{{Segment: segGhost, ID: "a"}}
	require.NoError(t, src.Contains(context.Background(), again))
	assert.Equal(t, segment.Unknown, again[0].State, "Unknown on request")

	states, err := src.Exists(context.Background(), []string{segAlpha, segGhost})
	require.NoError(t, err)
	assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, states)
}

func TestMemorySourceChanges(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	src := segmenttest.NewMemorySource(nil)

	changes, err := src.Changes(ctx)
	require.NoError(t, err)

	// the subscription exists once Changes returned: these writes are not lost, and the two of alpha coalesce
	src.Set(segAlpha, []string{"a"})
	src.Set(segAlpha, []string{"a", "b"})
	src.PinVersion("beta", "b1")

	var got []segment.Change

	for change, err := range changes {
		require.NoError(t, err)

		got = append(got, change)
		if len(got) == 2 {
			break
		}
	}

	assert.Equal(t, []segment.Change{{Segment: segAlpha, Version: "2"}, {Segment: "beta", Version: "b1"}}, got)

	ended, stop := context.WithCancel(context.Background())
	stream, err := src.Changes(ended)
	require.NoError(t, err)

	stop()

	for _, err := range stream {
		require.ErrorIs(t, err, context.Canceled)
	}

	_, err = src.Changes(ended)
	require.ErrorIs(t, err, context.Canceled, "no subscription on an ended context")
}

func TestASetAfterAPinNeverTakesAPinnedToken(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	src := segmenttest.NewMemorySource(map[string][]string{segAlpha: {"a"}})

	first, err := src.Version(ctx, segAlpha)
	require.NoError(t, err)
	require.Equal(t, "1", first)

	src.PinVersion(segAlpha, "2")
	src.Set(segAlpha, []string{"a", "b"})

	got, err := src.Version(ctx, segAlpha)
	require.NoError(t, err)
	assert.Equal(t, "3", got, "the counter skips the token that was pinned")
}

func TestOverlappingPublishesLeaveTheLatestVersion(t *testing.T) {
	t.Parallel()

	const (
		writers = 8
		rounds  = 25
	)

	ctx := t.Context()
	src := segmenttest.NewMemorySource(nil)

	changes, err := src.Changes(ctx)
	require.NoError(t, err)

	var wait sync.WaitGroup

	for range writers {
		wait.Go(func() {
			for range rounds {
				src.Set(segAlpha, []string{"a"})
			}
		})
	}

	wait.Wait()

	final, err := src.Version(ctx, segAlpha)
	require.NoError(t, err)

	src.Set("zz-sentinel", nil) // sorted after alpha: alpha is delivered before it, with its latest version

	last := ""

	for change, err := range changes {
		require.NoError(t, err)

		if change.Segment == "zz-sentinel" {
			break
		}

		last = change.Version
	}

	assert.Equal(t, final, last, "the subscriber ends with the version the store has")
}

func TestPinnedVersions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		token          string
		exists         bool
		wantAbsent     bool
		wantPinnedKept bool
	}{
		{name: "existing segment, the absent token is remapped", token: segment.AbsentVersion, exists: true},
		{name: "existing segment, another token is kept", token: "p1", exists: true, wantPinnedKept: true},
		{name: "missing segment, the absent token is itself", token: segment.AbsentVersion, wantAbsent: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := segmenttest.NewMemorySource(nil)
			if tt.exists {
				src.Set(segAlpha, []string{"a"})
			}

			src.PinVersion(segAlpha, tt.token)

			pinned, err := src.Version(context.Background(), segAlpha)
			require.NoError(t, err)
			assert.Equal(
				t,
				tt.wantAbsent,
				pinned == segment.AbsentVersion,
				"the absent token is for a segment that does not exist",
			)
			assert.Equal(t, tt.wantPinnedKept, pinned == tt.token && !tt.wantAbsent)

			src.Delete(segAlpha)

			gone, err := src.Version(context.Background(), segAlpha)
			require.NoError(t, err)
			assert.Equal(t, segment.AbsentVersion, gone)
			assert.Equal(t, tt.wantAbsent, pinned == gone, "a deletion always moves the version of an existing segment")
		})
	}
}

func TestFailMembersAfterAlsoFiresAtTheEndOfTheStream(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		members     []string
		after       int
		wantMembers int
		wantErr     bool
	}{
		{name: "after the last member", members: []string{"a", "b"}, after: 2, wantMembers: 2, wantErr: true},
		{name: "empty set, after zero", members: nil, after: 0, wantMembers: 0, wantErr: true},
		{name: "before the last member", members: []string{"a", "b"}, after: 1, wantMembers: 1, wantErr: true},
		{name: "beyond the end", members: []string{"a", "b"}, after: 3, wantMembers: 2},
		{name: "healed", members: []string{"a", "b"}, after: -1, wantMembers: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := segmenttest.NewMemorySource(map[string][]string{segAlpha: tt.members})
			src.Set(segAlpha, tt.members)
			src.FailMembersAfter(tt.after, errBoom)

			got, err := collect(src)
			assert.Len(t, got, tt.wantMembers)

			if tt.wantErr {
				require.ErrorIs(t, err, errBoom)

				return
			}

			require.NoError(t, err)
		})
	}
}

func TestAConsumerThatStopsEndsTheStreamWithoutTheInjectedError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		stopAt   int // the member after which the consumer stops
		wantSeen int
	}{
		{name: "first member", stopAt: 1, wantSeen: 1},
		{name: "the final member, the pending error is not delivered", stopAt: 2, wantSeen: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			src := segmenttest.NewMemorySource(map[string][]string{segAlpha: {"a", "b"}})
			src.FailMembersAfter(2, errBoom)

			seen := 0

			for id, err := range src.Members(context.Background(), segAlpha) {
				require.NoError(t, err, "the injected error is never delivered to a consumer that stopped")
				assert.NotEmpty(t, id)

				seen++
				if seen == tt.stopAt {
					break
				}
			}

			assert.Equal(t, tt.wantSeen, seen)
		})
	}
}
