package segmenttest_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"testing"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

func seedOf(src *segmenttest.MemorySource) segmenttest.Seed {
	return func(name string, ids []string) error {
		src.Set(name, ids)

		return nil
	}
}

//nolint:paralleltest // the suite measures the allocations of the whole process in one case
func TestMemorySourceSnapshotSuite(t *testing.T) {
	for _, missing := range []segment.MissingKey{"", segment.MissingUnknown} {
		t.Run("missing "+string(missing), func(t *testing.T) { //nolint:paralleltest // see above
			runSnapshotSuite(t, missing)
		})
	}
}

func runSnapshotSuite(t *testing.T, missing segment.MissingKey) {
	t.Helper()

	segmenttest.RunSnapshotSource(t, func() (segmenttest.SnapshotFixture, error) {
		src := segmenttest.NewMemorySource(nil)

		return segmenttest.SnapshotFixture{
			Source: src, Seed: seedOf(src), Remove: removeOf(src), Missing: missing,
		}, nil
	})
}

func TestMemorySourceVersionerSuite(t *testing.T) {
	t.Parallel()

	segmenttest.RunVersioner(t, func() (segmenttest.VersionerFixture, error) {
		src := segmenttest.NewMemorySource(nil)

		return segmenttest.VersionerFixture{Versioner: src, Seed: seedOf(src)}, nil
	})
}

var errGone = errors.New("the collection is gone")

// goneSource is a store that reports a segment that is not there as a failure of the read (KeepsGone).
type goneSource struct{ inner *segmenttest.MemorySource }

func (g goneSource) Version(ctx context.Context, name string) (string, error) {
	version, err := g.inner.Version(ctx, name)
	if err != nil {
		return "", fmt.Errorf("version: %w", err)
	}

	return version, nil
}

func (g goneSource) Members(ctx context.Context, name string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		for id, err := range g.inner.Members(ctx, name) {
			if errors.Is(err, segment.ErrSegmentMissing) {
				err = errGone
			}

			if !yield(id, err) {
				return
			}
		}
	}
}

func TestMemorySourceKeepsGoneSuite(t *testing.T) {
	t.Parallel()

	segmenttest.RunSnapshotSource(t, func() (segmenttest.SnapshotFixture, error) {
		src := segmenttest.NewMemorySource(nil)

		return segmenttest.SnapshotFixture{
			Source: goneSource{inner: src}, Seed: seedOf(src), Remove: removeOf(src), KeepsGone: true,
		}, nil
	})
}
