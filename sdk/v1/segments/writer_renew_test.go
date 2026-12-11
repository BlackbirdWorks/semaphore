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

		locks := 0

		for _, call := range mem.Calls() {
			if call == lockVIP {
				locks++
			}
		}

		// 100 seconds of reading with a life of a minute: taken once, renewed after each 20 seconds that passed
		assert.Equal(t, 5, locks)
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

		mem.AfterCall("LOCK", func() {
			mem.Expire(refOf(segVIP)) // the life ended, and another writer took the lock
			mem.Hold(refOf(segVIP), otherToken)
		})

		_, err := writer.SetFrom(t.Context(), segVIP, src)
		require.ErrorIs(t, err, segments.ErrLockLost)
		assert.Empty(t, mem.Members(refOf(segVIP)))
	})
}
