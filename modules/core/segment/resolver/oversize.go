package resolver

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// OversizeLogInterval is the least time between two log lines about ids over the limit, for one segment.
const OversizeLogInterval = time.Minute

// OversizeLog writes the line about an id over [Options.MaxIDBytes] for one segment, at most once each
// [OversizeLogInterval]: such an id arrives with the request, so a caller could send millions of them. Every refused
// id is counted by the observer, the line is only the notice for the operator. The zero value is ready to use and safe
// for concurrent use.
type OversizeLog struct {
	last atomic.Int64 // Unix nanoseconds of the last line, zero for none
}

// Due reports whether the line is due, and starts the next interval when it is: the caller that gets true writes the
// line with [OversizeLog.Write]. It reads the clock package and does not allocate.
func (l *OversizeLog) Due() bool {
	now := clock.Now().UnixNano()

	last := l.last.Load()
	if last != 0 && now-last < int64(OversizeLogInterval) {
		return false
	}

	return l.last.CompareAndSwap(last, now) // another caller of the same moment writes it
}

// Write writes the line. It never carries the id: the segment, the length and the limit only.
func (*OversizeLog) Write(ctx context.Context, logger *slog.Logger, segmentName string, length, limit int) {
	logger.LogAttrs(ctx, slog.LevelWarn,
		"a segment lookup id is longer than segments.resolver.maxIdBytes: it is not a member of any segment "+
			"(a longer id can never be stored); this line is written at most once a minute for each segment",
		slog.String("segment", segmentName), slog.Int("length", length), slog.Int("limit", limit))
}

// noteAbsent writes the line when the store changes its answer for a segment: a WARN the first time the segment is
// found missing (the segment says missingKey unknown, so its lookups stay Unknown), an INFO when it is found again.
// A lookup is one line for a change, not for each lookup. It never carries an id.
func (r *Resolver) noteAbsent(ctx context.Context, name string, absent bool) {
	if !absent && r.absentSegments.Load() == 0 {
		return // no segment is missing: the common case costs one load
	}

	sst := r.state(name)

	sst.mu.Lock()
	changed := sst.absent != absent
	sst.absent = absent
	sst.mu.Unlock()

	if !changed {
		return
	}

	logger := logctx.From(ctx)

	if absent {
		r.absentSegments.Add(1)
		logger.LogAttrs(ctx, slog.LevelWarn,
			"a segment does not exist in the store and says missingKey unknown: its lookups stay unknown and the "+
				"failure policy (onError) of the segment applies",
			slog.String("segment", name))

		return
	}

	r.absentSegments.Add(-1)
	logger.LogAttrs(ctx, slog.LevelInfo, "a segment that was missing exists in the store again",
		slog.String("segment", name))
}
