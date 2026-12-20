package keysync

import (
	"context"
	"log/slog"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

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
	msgMissing = "flag file: the prefix has no sorted set <prefix>:updated, so every pass reads the whole file and " +
		"finds its keys by a SCAN of the whole database; a writer that keeps the set makes the passes read only what " +
		"changed and read the flags it lists, with one SCAN of the database an hour"
	msgWrongType = "flag file: the key <prefix>:updated holds a value that is no sorted set (an old flag called " +
		":updated?), so every pass reads the whole file; that key is no flag and is left out"
	msgWorks    = "flag file: the sorted set works, passes read only what changed"
	msgNoMember = "flag file: keys under the prefix have no member in the sorted set, so they have no update time " +
		"(or members have a score of 0 or less); the keys are served; add them to the sorted set (ZADD) so that " +
		"the deltas see them; every pass reads the whole file until the writer does"
	msgMembers = "flag file: every key has a member in the sorted set again"
	msgDiffer  = "flag file: the sorted set and the keys differ (members with no key, or keys with no member); " +
		"the keys are served"
	msgAgree  = "flag file: the sorted set agrees with the keys again"
	msgFuture = "flag file: members have an update time in the future of the server clock; " +
		"they are served but do not move the sync mark"
	msgPast = "flag file: no member has an update time in the future any more"
	msgLag  = "flag file: the store answered with older data than the relay holds (a replica that lags, or a failover); " +
		"the flags held stay served and are not taken back until the store has caught up or the grace has passed"
	msgCaught  = "flag file: the store answers with the state the relay holds or a newer one again"
	msgNotJSON = "flag file: values that are no JSON are not read; " +
		"the flags keep the definition held (a flag with none held is absent)"
	msgReread    = "flag file: a full read went over the file again, as its keys and its sorted set differed"
	msgJSONAgain = "flag file: every flag value is JSON again"
)

// setState is what the sorted set of a flag file is, for the text of a line.
type setState int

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

	if trans.LaggingEntered {
		logger.LogAttrs(ctx, slog.LevelWarn, msgLag, where...)
	}

	if trans.LaggingLeft {
		logger.LogAttrs(ctx, slog.LevelInfo, msgCaught, where...)
	}
}

// reportMembers warns when keys have no member in the sorted set (or a member has no update time), once for each
// change of their number, and says when they all have one again. A file with no usable set says nothing: its state is
// already told by the line about the set. The count is logged, never a key.
func (r *Reader) reportMembers(ctx context.Context, file string, set *deltaset.Set, usable bool) {
	count := 0
	if usable {
		count = set.Stats().ItemsWithoutUpdate
	}

	r.mu.Lock()
	was := r.noMember[file]
	r.noMember[file] = count
	r.mu.Unlock()

	logger := logctx.From(ctx)
	where := []slog.Attr{slog.String("store", r.name), slog.String("file", file)}

	switch {
	case count > 0 && count != was:
		logger.LogAttrs(ctx, slog.LevelWarn, msgNoMember, append(where, slog.Int("keys", count))...)
	case count == 0 && was > 0 && usable:
		logger.LogAttrs(ctx, slog.LevelInfo, msgMembers, where...)
	}
}

// reportUnreadable logs the flags whose value is no JSON, once when their number changes. The number is the one the
// set counts ([deltaset.Stats].UnreadableItems), the one /info shows. The count is logged, never a key or a value.
func (r *Reader) reportUnreadable(ctx context.Context, file string, set *deltaset.Set) {
	count := set.Stats().UnreadableItems

	r.mu.Lock()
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
