package keysync

import (
	"context"
	"log/slog"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// setState is what the sorted set of a flag file is, for the text of a line.
type setState int

const (
	// setFound is a set that works: the transitions of the pass are logged as they are.
	setFound setState = iota
	// setMissing is a prefix with no sorted set.
	setMissing
	// setRefused is a prefix whose set the server does not let the user read.
	setRefused
)

// logState logs the changes of state of one pass, once each: the lines name the store and the flag file
// (configuration) and counts; nothing of a key, a value or the server. state tells why a delta is not available when
// it just became so.
func (r *Reader) logState(ctx context.Context, file string, trans deltaset.Transitions, state setState) {
	logger := logctx.From(ctx)
	prefix := r.name + " flag file: "
	where := slog.String("file", file)

	if trans.DeltaUnavailableEntered {
		switch state {
		case setRefused:
			logger.LogAttrs(ctx, slog.LevelError,
				prefix+"the server refuses the commands that read the sorted set of the prefix (multi, exec, zcard, "+
					"zrangebyscore, time); every pass reads the whole file until the user may run them", where)
		case setMissing, setFound:
			logger.LogAttrs(ctx, slog.LevelInfo,
				prefix+"the prefix has no sorted set <prefix>:updated, so every pass reads the whole file; "+
					"a writer that keeps the set makes the passes read only what changed", where)
		}
	}

	r.logPlain(ctx, trans, prefix, where)
}

// logPlain logs the changes of state that need no reason.
func (r *Reader) logPlain(ctx context.Context, trans deltaset.Transitions, prefix string, where slog.Attr) {
	logger := logctx.From(ctx)

	lines := []struct {
		text  string
		level slog.Level
		on    bool
	}{
		{"the sorted set works, passes read only what changed", slog.LevelInfo, trans.DeltaUnavailableCleared},
		{"keys under the prefix have no member in the sorted set, so they have no update time; " +
			"every pass reads the whole file until the writer adds them", slog.LevelWarn, trans.WithoutUpdateAppeared},
		{"every key has a member in the sorted set again", slog.LevelInfo, trans.WithoutUpdateCleared},
		{"the sorted set and the keys differ (members with no key, or keys with no member); the keys are served",
			slog.LevelWarn, trans.EnteredUnreconciled},
		{"the sorted set agrees with the keys again", slog.LevelInfo, trans.LeftUnreconciled},
		{"members have an update time in the future of the server clock; they are served but do not move the sync mark",
			slog.LevelWarn, trans.FutureAppeared},
		{"no member has an update time in the future any more", slog.LevelInfo, trans.FutureCleared},
	}

	for _, line := range lines {
		if line.on {
			logger.LogAttrs(ctx, line.level, prefix+line.text, where)
		}
	}
}

// reportUnreadable logs the flags whose value is no JSON, once when their number changes. A delta lists only the
// items it read: it adds the keys it found unreadable and drops the keys it read well; a full read replaces the set.
// A flag that is deleted leaves the count at the next full read (the count of the set finds the delete). The count is
// logged, never a key or a value.
func (r *Reader) reportUnreadable(ctx context.Context, file string, items []deltaset.Item, full bool) {
	r.mu.Lock()

	held := r.bad[file]
	if full || held == nil {
		held = map[string]struct{}{}
	}

	for _, item := range items {
		if item.Unreadable {
			held[item.Key] = struct{}{}
		} else {
			delete(held, item.Key)
		}
	}

	r.bad[file] = held
	count := len(held)
	change := r.broken.Observe(file, count, 0)

	r.mu.Unlock()

	logger := logctx.From(ctx)
	prefix := r.name + " flag file: "

	switch change {
	case storekit.LeftOutSame:
	case storekit.LeftOutCleared:
		logger.LogAttrs(ctx, slog.LevelInfo, prefix+"every flag value is JSON again", slog.String("file", file))
	case storekit.LeftOutChanged:
		logger.LogAttrs(ctx, slog.LevelWarn,
			prefix+"values that are no JSON are not read; the flags keep the definition held (a flag with none held is absent)",
			slog.String("file", file), slog.Int("items", count))
	}
}
