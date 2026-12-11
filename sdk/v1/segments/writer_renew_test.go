package segments_test

import (
	"io"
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
