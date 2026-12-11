package segments_test

import (
	"errors"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const lockVIP = "LOCK vip"

// slowSource is an input that takes a long time: each record moves the clock.
type slowSource struct {
	ctl  *clocktest.Control
	ids  []string
	step time.Duration
}

func (s *slowSource) Next() (segmentadmin.Record, error) {
	if len(s.ids) == 0 {
		return segmentadmin.Record{}, io.EOF
	}

	s.ctl.StepElapsed(s.step)

	id := s.ids[0]
	s.ids = s.ids[1:]

	return segmentadmin.Record{ID: id}, nil
}

// TestWriter_lockRenewedDuringLongReads: a call whose input takes longer than the life of the lock renews the lock
// while it reads, so that it keeps it, and it counts one lock call for each third of the life that
// passed. The clock is driven by the test (the test runs alone in a child process).
func TestWriter_lockRenewedDuringLongReads(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, ctl *clocktest.Control) {
		t.Helper()

		mem := segmentstest.NewMemory()
		writer := newWriter(t, mem, segments.WithLockTTL(time.Minute), segments.WithSwapShare(0))

		src := &slowSource{ctl: ctl, ids: []string{"a", "b", "c", "d"}, step: 25 * time.Second}

		rep, err := writer.SetFrom(t.Context(), segVIP, src)
		require.NoError(t, err)

		assert.Equal(t, int64(4), rep.Added)

		locks, renews := 0, 0

		for _, call := range mem.Calls() {
			switch call {
			case lockVIP:
				locks++
			case "RENEW vip":
				renews++
			}
		}

		// 100 seconds of reading with a life of a minute: taken once, renewed after each 20 seconds that passed
		assert.Equal(t, [2]int{1, 4}, [2]int{locks, renews})
		assert.Equal(t, segments.DefaultLockTTL, time.Minute)
	})
}

func TestWriter_lockLostDuringLongReads(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, ctl *clocktest.Control) {
		t.Helper()

		mem := segmentstest.NewMemory()
		writer := newWriter(t, mem, segments.WithLockTTL(time.Minute), segments.WithSwapShare(0))
		src := &slowSource{ctl: ctl, ids: []string{"a", "b", "c"}, step: 25 * time.Second}

		mem.AfterCall("RENEW", func() {
			mem.Expire(refOf(segVIP)) // the life ended, and another writer took the lock
			mem.Hold(refOf(segVIP), otherToken)
		})

		_, err := writer.SetFrom(t.Context(), segVIP, src)
		require.ErrorIs(t, err, segments.ErrLockLost)
		assert.Empty(t, mem.Members(refOf(segVIP)))
	})
}

// otherWriterTakesAndLeaves is what happens in the stall of the first writer: its lock ended, another writer took the
// lock, added a member and released it. nobody is true for a stall in which no other writer came.
func otherWriterTakesAndLeaves(t *testing.T, mem *segmentstest.Memory, nobody bool) func() {
	t.Helper()

	return func() {
		ref := refOf(segVIP)

		mem.Expire(ref)

		if nobody {
			return
		}

		held, err := mem.Lock(t.Context(), ref, otherToken, time.Minute)
		require.NoError(t, err)
		require.True(t, held)

		_, applied, err := mem.Apply(t.Context(), ref, &store.Change{
			Token: otherToken, Batches: [][]string{{"x"}}, TTL: time.Minute,
		})
		require.NoError(t, err)
		require.True(t, applied)
		require.NoError(t, mem.Unlock(t.Context(), ref, otherToken))
	}
}

// strictRenewRow runs one row of the strict renewal: a lock that ended is not taken again by the renewal, whether
// another writer came in between (and changed the members, and left) or nobody did: the call has read members that may
// be stale, so it ends with ErrLockLost, applies nothing of its diff, and leaves what the other writer wrote. Each row
// is a top-level test of its own because the clock is driven in a child process.
func strictRenewRow(t *testing.T, nobody bool, wantMembers []string) {
	t.Helper()

	clocktest.Isolated(t, func(t *testing.T, ctl *clocktest.Control) {
		t.Helper()

		mem := segmentstest.NewMemory()
		writer := newWriter(t, mem, segments.WithLockTTL(time.Minute), segments.WithSwapShare(0))
		src := &slowSource{ctl: ctl, ids: []string{"a", "b", "c", "d"}, step: 25 * time.Second}

		mem.AfterCall("RENEW", otherWriterTakesAndLeaves(t, mem, nobody))

		rep, err := writer.SetFrom(t.Context(), segVIP, src)
		require.ErrorIs(t, err, segments.ErrLockLost)
		assert.Equal(t, wantMembers, mem.Members(refOf(segVIP)))
		assert.Zero(t, rep.Added)
	})
}

func TestWriter_renewIsStrictAfterTakeOver(t *testing.T) {
	t.Parallel()

	strictRenewRow(t, false, []string{"x"})
}

func TestWriter_renewIsStrictWhenNobodyCame(t *testing.T) {
	t.Parallel()

	strictRenewRow(t, true, []string{})
}

// TestWriter_swapNeverTakesAnEndedLock: the swap of a snapshot set rests on the members that the call read. When the
// lock ended in the stall between the mark and the swap, the swap is refused with ErrLockLost and nothing of the stale
// list is applied, whether another writer came in between (and added a member, and left) or nobody did. The pending
// mark of the call stays for the next writer or Bump, and nobody is told.
func TestWriter_swapNeverTakesAnEndedLock(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantMembers []string
		nobody      bool
	}{
		{name: "another writer added a member and left", wantMembers: []string{"a", "b", "x"}},
		{name: "nobody came", nobody: true, wantMembers: []string{"a", "b"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(refOf(segVIP), "a", "b")

			writer := newWriter(t, mem, segments.WithSwapShare(0.5))

			mem.AfterCall("SETPENDING", otherWriterTakesAndLeaves(t, mem, tt.nobody))

			rep, err := writer.Set(t.Context(), segVIP, []string{"a", "c"})
			require.ErrorIs(t, err, segments.ErrLockLost)

			members := mem.Members(refOf(segVIP))
			slices.Sort(members)

			assert.Equal(t, tt.wantMembers, members, "nothing of the stale list was applied")
			assert.False(t, rep.Swapped)
			assert.Empty(t, mem.Version(vipVersion), "nobody was told")
			assert.NotEmpty(t, mem.Hash(vipMeta)["pending"], "the mark stays for the next writer")
			assert.NotContains(t, mem.Calls(), metaVIP)
			assert.Contains(t, mem.Calls(), replaceVIP, "the store refused the swap itself: no renewal call came first")
		})
	}
}

// TestWriter_renewFailureWithoutAnAnswer: a renewal that fails with the network (no answer about the lock) after a
// batch was sent leaves the call unable to prove that it holds the lock. It raises the version only, so that relays
// read again, leaves the layout, mode and count of the record and its own pending mark, releases the lock by token, and
// returns the error inside ErrPartial (not ErrLockLost).
func TestWriter_renewFailureWithoutAnAnswer(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, ctl *clocktest.Control) {
		t.Helper()

		mem := segmentstest.NewMemory()
		ref := refOf(segVIP)

		mem.PlantMeta(vipMeta, &store.MetaWrite{
			UpdatedAt: time.Unix(1, 0).UTC(), Layout: store.LayoutSet, Mode: modeSnapshot, Members: 5, HasMembers: true,
		})

		before := mem.Hash(vipMeta)

		writer := newWriter(
			t, mem, segments.WithLockTTL(time.Minute), segments.WithSwapShare(0), segments.WithBatchSize(1),
			segments.WithPipeline(1),
		)
		src := &slowSource{ctl: ctl, ids: []string{"a", "b", "c"}, step: 25 * time.Second}

		mem.Fail("RENEW", 1) // the first renewal, after the first batch was sent

		_, err := writer.AddFrom(t.Context(), segVIP, src)
		require.ErrorIs(t, err, segments.ErrPartial)
		require.ErrorIs(t, err, segmentstest.ErrInjected)
		require.NotErrorIs(t, err, segments.ErrLockLost)

		assert.Equal(t, []string{"a"}, mem.Members(ref), "no member was written after the failed renewal")

		after := mem.Hash(vipMeta)
		pending := after["pending"]
		delete(after, "pending")

		assert.NotEmpty(t, pending, "the mark of the call stays: it could not prove that it was the owner")
		assert.Equal(t, "2", after["version"], "the version moved")
		assert.NotEqual(t, before["updatedAt"], after["updatedAt"])

		after["version"], after["updatedAt"] = before["version"], before["updatedAt"]
		assert.Equal(t, before, after, "layout, mode and count are as they were")
		assert.False(t, mem.Held(ref), "the lock was released by token")
	})
}

// TestWriter_lockLostAtTheFirstBatch: a lock that another writer took before the first batch was written leaves the
// call with ErrLockLost alone (nothing landed, so it is not partial); a lock lost after a batch landed is ErrLockLost
// inside ErrPartial, with the members that were confirmed.
func TestWriter_lockLostAtTheFirstBatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		after       string
		wantMembers []string
		wantPartial bool
	}{
		{after: "SETPENDING", wantMembers: []string{}, wantPartial: false},
		{after: "APPLY", wantMembers: []string{"a"}, wantPartial: true},
	}

	for _, tt := range tests {
		t.Run(tt.after, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			writer := newWriter(t, mem, segments.WithSwapShare(0), segments.WithBatchSize(1), segments.WithPipeline(1))

			mem.AfterCall(tt.after, func() { mem.Hold(refOf(segVIP), otherToken) })

			_, err := writer.Add(t.Context(), segVIP, []string{"a", "b"})
			require.ErrorIs(t, err, segments.ErrLockLost)
			assert.Equal(t, tt.wantPartial, errors.Is(err, segments.ErrPartial))
			assert.Equal(t, tt.wantMembers, mem.Members(refOf(segVIP)))
		})
	}
}
