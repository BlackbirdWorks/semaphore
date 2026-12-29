package segments_test

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// stuckCount is a store whose count of the members ends only with its context, as a SCAN over a very large database
// that does not finish in time. It keeps what the deadline of the count leaves to the metadata write.
type stuckCount struct {
	*segmentstest.Memory

	countEnd chan time.Time // the deadline of the count, buffered: the writer may not wait for the count
	left     time.Duration
}

// deafCount is a store whose count of the members does not look at its context, as a go-redis client without
// ContextTimeoutEnabled that waits on a socket: it ends only when the test releases it, and then fails or panics.
type deafCount struct {
	*segmentstest.Memory

	release chan struct{}
	counts  atomic.Int64
	panics  bool
}

func (s *stuckCount) Count(ctx context.Context, _ *store.Ref, _ int) (int64, bool, error) {
	deadline, _ := ctx.Deadline()
	s.countEnd <- deadline

	<-ctx.Done()

	return 0, false, fmt.Errorf("count: %w", ctx.Err())
}

func (s *stuckCount) WriteMeta(
	ctx context.Context, lease *store.Lease, key string, meta *store.MetaWrite,
) (int64, error) {
	writeEnd, _ := ctx.Deadline()
	s.left = writeEnd.Sub(<-s.countEnd)

	version, err := s.Memory.WriteMeta(ctx, lease, key, meta)
	if err != nil {
		return 0, fmt.Errorf("write metadata: %w", err)
	}

	return version, nil
}

func (s *deafCount) Count(ctx context.Context, ref *store.Ref, limit int) (int64, bool, error) {
	s.counts.Add(1)

	if s.panics {
		panic("count")
	}

	<-s.release

	count, more, err := s.Memory.Count(ctx, ref, limit)
	if err != nil {
		return 0, false, fmt.Errorf("count: %w", err)
	}

	return count, more, nil
}

// TestWriter_slowCount pins that a count of the members that does not finish leaves the metadata write its time: the
// metadata is written without a count and the call succeeds.
func TestWriter_slowCount(t *testing.T) {
	t.Parallel()

	const (
		// a set whose key is outside the slot of its metadata key is counted by a command before the write
		segFlat  = "flat"
		flatKey  = "audiences:flat"
		flatMeta = "semaphore:segment:{flat}:meta"
		// short ends a stuck count at once
		short = 20 * time.Millisecond
		// finish is the time of the steps that follow a change
		finish = 10 * time.Second
	)

	flat := &store.Ref{Name: segFlat, Key: flatKey, Layout: store.LayoutSet}

	tests := []struct {
		call        func(ctx context.Context, w *segments.Writer) (*segments.Report, error)
		ref         *store.Ref
		name        string
		meta        string
		wantMembers string
		wantVersion string
		bound       time.Duration
		reserve     time.Duration
		// wantLeft is the least time between the end of the count and the end of the metadata write
		wantLeft time.Duration
	}{
		{
			name:        "add to a set",
			bound:       short,
			wantLeft:    finish - time.Second,
			ref:         flat,
			meta:        flatMeta,
			wantVersion: "1",
			call: func(ctx context.Context, w *segments.Writer) (*segments.Report, error) {
				return w.Add(ctx, segFlat, []string{"b"})
			},
		},
		{
			name:        "remove from a set",
			bound:       short,
			wantLeft:    finish - time.Second,
			ref:         flat,
			meta:        flatMeta,
			wantVersion: "1",
			call: func(ctx context.Context, w *segments.Writer) (*segments.Report, error) {
				return w.Remove(ctx, segFlat, []string{"a"})
			},
		},
		{
			name:        "bump of a keys segment",
			bound:       short,
			wantLeft:    finish - time.Second,
			ref:         refOf(segCats),
			meta:        catsMeta,
			wantVersion: "1",
			call: func(ctx context.Context, w *segments.Writer) (*segments.Report, error) {
				return w.Bump(ctx, segCats)
			},
		},
		{
			// the bound alone would let the count use the whole time: only the reserve leaves the write some
			name: "the reserve ends a long count", bound: time.Hour, reserve: finish - short, wantLeft: finish - short,
			ref:  flat,
			meta: flatMeta, wantVersion: "1",
			call: func(ctx context.Context, w *segments.Writer) (*segments.Report, error) {
				return w.Add(ctx, segFlat, []string{"b"})
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(tt.ref, "a")

			defs := append(definitions(), segments.Definition{Name: segFlat, Key: flatKey})
			backend := &stuckCount{Memory: mem, countEnd: make(chan time.Time, 1)}
			writer, err := segments.New(backend, defs, segments.WithCountBudget(tt.bound, tt.reserve))
			require.NoError(t, err)

			rep, err := tt.call(instantCtx(t), writer)
			require.NoError(t, err)

			hash := mem.Hash(tt.meta)
			assert.Equal(t, tt.wantVersion, hash[versionID])
			assert.Equal(t, tt.wantMembers, hash["members"])
			assert.Equal(t, int64(1), rep.MetaWritten)
			assert.GreaterOrEqual(t, backend.left, tt.wantLeft)
		})
	}
}

// TestWriter_deafCount pins that a count that ignores its context does not hold a call past the bound of the count:
// the metadata is written without a count, and no second count of the segment starts while the first one runs.
func TestWriter_deafCount(t *testing.T) {
	t.Parallel()

	const (
		segFlat  = "flat"
		flatMeta = "semaphore:segment:{flat}:meta"
		short    = 20 * time.Millisecond
		// long is never reached by a count that returns at once, however late its goroutine runs
		long = time.Hour
		// hang only ends a test that would not end
		hang      = time.Minute
		abandoned = "stopped waiting for the count of the members of a segment: its member count stays unknown"
		skipped   = "skipped the count of the members of a segment: an earlier count has not returned"
	)

	warning := func(msg string) slogutil.Entry {
		return slogutil.Entry{Level: slog.LevelWarn, Message: msg, Attrs: []slog.Attr{
			slog.String("segment", segFlat), slog.Duration("bound", short),
		}}
	}

	flat := &store.Ref{Name: segFlat, Key: "audiences:flat", Layout: store.LayoutSet}

	tests := []struct {
		name        string
		wantMembers string
		wantVersion string
		wantWarns   []slogutil.Entry
		bound       time.Duration
		calls       int
		wantCounts  int64
		panics      bool
	}{
		{
			name: "the call ends at the bound", bound: short, calls: 1, wantCounts: 1, wantVersion: "1",
			wantWarns: []slogutil.Entry{warning(abandoned)},
		},
		{
			name: "one count of a segment at a time", bound: short, calls: 3, wantCounts: 1, wantVersion: "3",
			wantWarns: []slogutil.Entry{warning(abandoned), warning(skipped)},
		},
		{
			name: "a panic of the count leaves it unknown", bound: long, panics: true,
			calls: 2, wantCounts: 2, wantVersion: "2",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(flat, "a")

			backend := &deafCount{Memory: mem, release: make(chan struct{}), panics: tt.panics}
			release := sync.OnceFunc(func() { close(backend.release) })
			t.Cleanup(release)

			defs := append(definitions(), segments.Definition{Name: segFlat, Key: flat.Key})
			writer, err := segments.New(backend, defs, segments.WithCountBudget(tt.bound, time.Second))
			require.NoError(t, err)

			logger, logs := slogutil.NewObserver(slog.LevelWarn)
			ctx := logctx.With(instantCtx(t), logger)
			done := make(chan struct{})

			go func() {
				defer close(done)

				for i := range tt.calls {
					_, addErr := writer.Add(ctx, segFlat, []string{strconv.Itoa(i)})
					assert.NoError(t, addErr)
				}
			}()

			require.Eventually(t, func() bool {
				select {
				case <-done:
					return true
				default:
					return false
				}
			}, hang, time.Millisecond, "the count held the call")

			// a count that was left behind may not have started when its call returned
			require.Eventually(t, func() bool { return backend.counts.Load() >= tt.wantCounts }, hang, time.Millisecond)

			hash := mem.Hash(flatMeta)
			assert.Equal(t, tt.wantVersion, hash[versionID])
			assert.Equal(t, tt.wantMembers, hash["members"])
			assert.Equal(t, tt.wantCounts, backend.counts.Load())

			var warns []slogutil.Entry

			for _, entry := range logs.All() {
				if entry.Level == slog.LevelWarn {
					warns = append(warns, entry)
				}
			}

			assert.Equal(t, tt.wantWarns, warns)

			if tt.panics {
				return
			}

			release()

			// the count that was left behind has returned: the segment is counted again
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				_, bumpErr := writer.Bump(ctx, segFlat)
				assert.NoError(c, bumpErr)
				assert.Equal(c, strconv.Itoa(1+tt.calls), mem.Hash(flatMeta)["members"])
			}, hang, time.Millisecond)
		})
	}
}
