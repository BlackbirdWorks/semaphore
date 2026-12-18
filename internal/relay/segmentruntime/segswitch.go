package segmentruntime

import (
	"context"
	"fmt"
	"iter"
	"sync/atomic"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// switchSource is the source of a snapshot holder that a new generation of the segments object takes over: the holder
// keeps its set and its token, and reads from the provider of the binding that polls it from then on.
type switchSource struct {
	cur atomic.Pointer[segment.SnapshotSource]
}

func newSwitchSource(src segment.SnapshotSource) *switchSource {
	s := &switchSource{}
	s.set(src)

	return s
}

// Version implements [segment.Versioner].
func (s *switchSource) Version(ctx context.Context, name string) (string, error) {
	version, err := (*s.cur.Load()).Version(ctx, name)
	if err != nil {
		return "", fmt.Errorf("current segment source: %w", err)
	}

	return version, nil
}

// Members implements [segment.SnapshotSource].
func (s *switchSource) Members(ctx context.Context, name string) iter.Seq2[string, error] {
	return (*s.cur.Load()).Members(ctx, name)
}

func (s *switchSource) set(src segment.SnapshotSource) { s.cur.Store(&src) }
