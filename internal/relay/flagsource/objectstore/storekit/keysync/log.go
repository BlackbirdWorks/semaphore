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

// The lines of the log. They name the store and the flag file (configuration) and counts; nothing of a key, a value or
// the server.
const (
	msgRefused = "flag file: the server refuses the commands that read the sorted set of the prefix (multi, exec, " +
		"zcard, zrangebyscore, time); every pass reads the whole file until the user may run them"
	msgMissing = "flag file: the prefix has no sorted set <prefix>:updated, so every pass reads the whole file; " +
		"a writer that keeps the set makes the passes read only what changed"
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

// logState logs the changes of state of one pass, once each. state tells why a delta is not available when it just
// became so.
func (r *Reader) logState(ctx context.Context, file string, trans deltaset.Transitions, state setState) {
	logger := logctx.From(ctx)
	where := []slog.Attr{slog.String("store", r.name), slog.String("file", file)}

	if trans.DeltaUnavailableEntered {
		switch state {
		case setRefused:
			logger.LogAttrs(ctx, slog.LevelError, msgRefused, where...)
		case setMissing, setFound:
			logger.LogAttrs(ctx, slog.LevelInfo, msgMissing, where...)
		}
	}

	logTransitions(ctx, trans, where)
}

// logTransitions logs the changes of state that need no reason.
func logTransitions(ctx context.Context, trans deltaset.Transitions, where []slog.Attr) {
	logger := logctx.From(ctx)

	if trans.DeltaUnavailableCleared {
		logger.LogAttrs(ctx, slog.LevelInfo, msgWorks, where...)
	}

	if trans.WithoutUpdateAppeared {
		logger.LogAttrs(ctx, slog.LevelWarn, msgNoMember, where...)
	}

	if trans.WithoutUpdateCleared {
		logger.LogAttrs(ctx, slog.LevelInfo, msgMembers, where...)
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
