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
	// setWrongType is a prefix whose set key holds a value that is no sorted set.
	setWrongType
)

// The lines of the log. They name the store and the flag file (configuration) and counts; nothing of a key, a value or
// the server.
const (
	msgRefused = "flag file: the server refuses the commands that read the sorted set of the prefix (multi, exec, " +
		"zcard, zrangebyscore, time); every pass reads the whole file until the user may run them"
	msgMissing = "flag file: the prefix has no sorted set <prefix>:updated, so every pass reads the whole file; " +
		"a writer that keeps the set makes the passes read only what changed"
	msgWrongType = "flag file: the key <prefix>:updated holds a value that is no sorted set (an old flag called " +
		":updated?), so every pass reads the whole file; that key is no flag and is left out"
	msgWorks    = "flag file: the sorted set works, passes read only what changed"
	msgNoMember = "flag file: keys under the prefix have no member in the sorted set, so they have no update time; " +
		"every pass reads the whole file until the writer adds them"
	msgMembers = "flag file: every key has a member in the sorted set again"
	msgDiffer  = "flag file: the sorted set and the keys differ (members with no key, or keys with no member); " +
		"the keys are served"
	msgAgree  = "flag file: the sorted set agrees with the keys again"
	msgFuture = "flag file: members have an update time in the future of the server clock; " +
		"they are served but do not move the sync mark"
	msgPast    = "flag file: no member has an update time in the future any more"
	msgNotJSON = "flag file: values that are no JSON are not read; " +
		"the flags keep the definition held (a flag with none held is absent)"
	msgJSONAgain = "flag file: every flag value is JSON again"
)

// unavailable marks the file as one that is read in full at every pass and says why, once for each reason: the lines
// name the store and the file, and nothing of a key or of the server.
func (r *Reader) unavailable(ctx context.Context, set *deltaset.Set, file string, state setState) {
	set.MarkDeltaUnavailable()

	r.mu.Lock()
	prev, had := r.why[file]
	r.why[file] = state
	r.mu.Unlock()

	if had && prev == state {
		return
	}

	logger := logctx.From(ctx)
	where := []slog.Attr{slog.String("store", r.name), slog.String("file", file)}

	switch state {
	case setRefused:
		logger.LogAttrs(ctx, slog.LevelError, msgRefused, where...)
	case setWrongType:
		logger.LogAttrs(ctx, slog.LevelError, msgWrongType, where...)
	case setMissing, setFound:
		logger.LogAttrs(ctx, slog.LevelInfo, msgMissing, where...)
	}
}

// logState logs the changes of state of one pass, once each.
func (r *Reader) logState(ctx context.Context, file string, trans deltaset.Transitions) {
	logger := logctx.From(ctx)
	where := []slog.Attr{slog.String("store", r.name), slog.String("file", file)}

	if trans.DeltaUnavailableCleared {
		r.mu.Lock()
		delete(r.why, file)
		r.mu.Unlock()

		logger.LogAttrs(ctx, slog.LevelInfo, msgWorks, where...)
	}

	if trans.EnteredUnreconciled {
		logger.LogAttrs(ctx, slog.LevelWarn, msgDiffer, where...)
	}

	if trans.LeftUnreconciled {
		logger.LogAttrs(ctx, slog.LevelInfo, msgAgree, where...)
	}

	if trans.FutureAppeared {
		logger.LogAttrs(ctx, slog.LevelWarn, msgFuture, where...)
	}

	if trans.FutureCleared {
		logger.LogAttrs(ctx, slog.LevelInfo, msgPast, where...)
	}
}

// reportMembers warns once when keys have no member in the sorted set, and says when they all have one again. A file
// with no usable set says nothing: its state is already told by the line about the set (every key lacks a member then).
func (r *Reader) reportMembers(ctx context.Context, file string, set *deltaset.Set, usable bool) {
	without := usable && set.Stats().ItemsWithoutUpdate > 0

	r.mu.Lock()
	was := r.noMember[file]
	r.noMember[file] = without
	r.mu.Unlock()

	logger := logctx.From(ctx)
	where := []slog.Attr{slog.String("store", r.name), slog.String("file", file)}

	switch {
	case without && !was:
		logger.LogAttrs(ctx, slog.LevelWarn, msgNoMember, where...)
	case !without && was && usable:
		logger.LogAttrs(ctx, slog.LevelInfo, msgMembers, where...)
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
	store, name := slog.String("store", r.name), slog.String("file", file)

	switch change {
	case storekit.LeftOutSame:
	case storekit.LeftOutCleared:
		logger.LogAttrs(ctx, slog.LevelInfo, msgJSONAgain, store, name)
	case storekit.LeftOutChanged:
		logger.LogAttrs(ctx, slog.LevelWarn, msgNotJSON, store, name, slog.Int("items", count))
	}
}
