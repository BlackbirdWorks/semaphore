package segments_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

// probeSource is a slow input: every record takes step of elapsed time, and after the time has passed another writer
// tries the segment.
type probeSource struct {
	ctl     *clocktest.Control
	line    *keeperLine
	onRead  func()
	ids     []string
	step    time.Duration
	started int
}

func (p *probeSource) Next() (segmentadmin.Record, error) {
	if len(p.ids) == 0 {
		return segmentadmin.Record{}, io.EOF
	}

	p.ctl.StepElapsed(p.step)
	p.line.tick(p.line != nil)
	p.started++
	p.onRead()

	id := p.ids[0]
	p.ids = p.ids[1:]

	return segmentadmin.Record{ID: id}, nil
}

// streaming runs one of the two streaming calls over the source.
func streaming(
	ctx context.Context, t *testing.T, writer *segments.Writer, remove bool, src iter.Seq2[string, error],
) error {
	t.Helper()

	call := writer.AddFrom
	if remove {
		call = writer.RemoveFrom
	}

	_, err := call(ctx, segVIP, src)
	if err != nil {
		return fmt.Errorf("streaming call: %w", err)
	}

	return nil
}

// TestWriter_streamingKeepsTheLock: a streaming call whose input takes 100 s keeps the one-minute lock by renewing it
// while it reads (AddFrom and RemoveFrom, which only wrote before), and a second writer is refused for all that time.
func TestWriter_streamingKeepsTheLock(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, ctl *clocktest.Control) {
		t.Helper()

		for _, remove := range []bool{false, true} {
			mem := segmentstest.NewMemory()
			mem.WithLockExpiry()
			mem.Seed(refOf(segVIP), "a", "b", "c", "d")

			line := newKeeperLine()
			line.followRenewals(mem, nil)

			first := newWriter(t, mem, segments.WithLockTTL(time.Minute), segments.WithSwapShare(0))
			second := newWriter(t, mem, segments.WithLockTTL(time.Minute), segments.WithSwapShare(0))

			var refused, tries int

			src := &probeSource{ctl: ctl, line: line, ids: []string{"a", "b", "c", "d"}, step: 25 * time.Second}
			src.onRead = func() {
				tries++

				_, err := second.Add(instantCtx(t), segVIP, []string{"x"})
				if errors.Is(err, segments.ErrWriterRunning) {
					refused++
				}
			}

			err := streaming(line.ctx(t), t, first, remove, stream(src))
			require.NoError(t, err)

			assert.Equal(t, 4, tries)
			assert.Equal(t, 4, refused, "the second writer was refused at every step of the 100 s read")

			locks, renews := 0, 0

			for _, call := range mem.Calls() {
				switch call {
				case lockVIP:
					locks++
				case "RENEW vip":
					renews++
				}
			}

			// taken once, and once more by each probe; renewed after each 20 s that passed
			assert.Equal(t, [2]int{1 + tries, 4}, [2]int{locks, renews})
		}
	})
}

// TestWriter_streamingStallLosesTheLock is the mirror: one read that stalls for longer than the life of the lock (no
// renewal can happen inside it) lets the second writer take over, and the first one finds out at its next write.
func TestWriter_streamingStallLosesTheLock(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, ctl *clocktest.Control) {
		t.Helper()

		for _, remove := range []bool{false, true} {
			mem := segmentstest.NewMemory()
			mem.WithLockExpiry()
			mem.Seed(refOf(segVIP), "a", "b")

			first := newWriter(t, mem, segments.WithLockTTL(time.Minute), segments.WithSwapShare(0))

			var took bool

			src := &probeSource{ctl: ctl, ids: []string{"a", "b"}, step: 100 * time.Second}
			src.onRead = func() { // the second writer takes the lock that lived its minute, and keeps it
				if !took {
					var err error

					took, err = mem.Lock(instantCtx(t), refOf(segVIP), otherToken, time.Minute)
					assert.NoError(t, err)
				}
			}

			err := streaming(instantCtx(t), t, first, remove, stream(src))

			require.True(t, took, "the lock had lived its minute: the second writer took it")
			require.ErrorIs(t, err, segments.ErrLockLost)
			assert.Equal(t, []string{"a", "b"}, mem.Members(refOf(segVIP)), "the first writer changed nothing")
		}
	})
}
