package dynamostore

import (
	"context"
	"log/slog"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const (
	msgIndexUnusable = "dynamodb file: the index changed cannot be used (it is missing, or the request or the " +
		"permission to query it is refused); every pass reads the whole file until it works: create the index on the " +
		"table named by the setting table"
	msgIndexWorks = "dynamodb file: the index changed works again"
)

// logTransitions logs the changes of state of one pass, once each: the lines name the connection, the table and the
// file (configuration), and count; nothing of an item.
func (s *Store) logTransitions(ctx context.Context, file string, res deltaset.Result) {
	logger := logctx.From(ctx)
	trans := res.Transitions
	where := s.where(file)

	if trans.WithoutUpdateAppeared {
		logger.LogAttrs(
			ctx,
			slog.LevelWarn,
			"dynamodb file: items without an update time are served; every pass reads the whole file until they have one",
			where...)
	}

	if trans.WithoutUpdateCleared {
		logger.LogAttrs(ctx, slog.LevelInfo, "dynamodb file: no item is without an update time any more", where...)
	}

	if trans.FutureAppeared {
		logger.LogAttrs(
			ctx,
			slog.LevelWarn,
			"dynamodb file: items have an update time in the future of the store clock; they are served "+
				"but do not move the sync mark",
			append(where, slog.Int("items", res.FutureItems))...)
	}

	if trans.LaggingEntered {
		logger.LogAttrs(
			ctx,
			slog.LevelWarn,
			"dynamodb file: the table answered with older data than the relay holds; the flags held stay served until it "+
				"has caught up or the grace has passed",
			where...)
	}

	if trans.LaggingLeft {
		logger.LogAttrs(
			ctx,
			slog.LevelInfo,
			"dynamodb file: the table answers with the state held or a newer one again",
			where...)
	}

	if trans.FutureCleared {
		logger.LogAttrs(
			ctx,
			slog.LevelInfo,
			"dynamodb file: no item has an update time in the future any more",
			where...)
	}

	if trans.StoreNowLost {
		logger.LogAttrs(ctx, slog.LevelWarn,
			"dynamodb file: the answers carry no usable Date header; a far-future update time cannot be told", where...)
	}
}

// where are the attributes that name the place of a line: configuration only.
func (s *Store) where(file string) []slog.Attr {
	return []slog.Attr{
		slog.String("connection", s.connection),
		slog.String("table", s.table),
		slog.String("file", file),
	}
}

// reportLeftOut logs what a full read left out of the file, once when it appears or when the count changes.
func (s *Store) reportLeftOut(ctx context.Context, file string, set *deltaset.Set, notFlag int) {
	s.mu.Lock()

	if !s.current(file, set) {
		s.mu.Unlock()

		return // an orphaned pass: the file has a set of its own now
	}

	change := s.leftOut.Observe(file, notFlag, 0)

	s.mu.Unlock()

	logger := logctx.From(ctx)
	where := s.where(file)

	switch change {
	case storekit.LeftOutSame:
	case storekit.LeftOutCleared:
		logger.LogAttrs(ctx, slog.LevelInfo, "dynamodb file: no items are left out any more", where...)
	case storekit.LeftOutChanged:
		logger.LogAttrs(ctx, slog.LevelError,
			"dynamodb file: items that are no flag of the file are left out",
			append(where, slog.Int("items", notFlag))...)
	}
}

// logIndex logs the change of state of the index changed: the ERROR once when a delta cannot use it (the pass read the
// file in full instead), the INFO once when a delta works again.
func (s *Store) logIndex(ctx context.Context, file string, trans deltaset.Transitions) {
	logger := logctx.From(ctx)

	if trans.DeltaUnavailableEntered {
		logger.LogAttrs(ctx, slog.LevelError, msgIndexUnusable, s.where(file)...)
	}

	if trans.DeltaUnavailableCleared {
		logger.LogAttrs(ctx, slog.LevelInfo, msgIndexWorks, s.where(file)...)
	}
}

// reportUnreadable logs the flags whose item cannot be read, once when their number changes. A delta lists only the
// items it read: it adds the keys it found unreadable and drops the keys it read well; a full read replaces the set.
// A tombstone read by a delta is an item that reads well, so a deleted unreadable item leaves the count at once; one
// removed from the table with no tombstone leaves it at the next full read. The count is logged, never a key or a
// definition.
func (s *Store) reportUnreadable(ctx context.Context, file string, set *deltaset.Set, got harvest, full bool) {
	s.mu.Lock()

	if !s.current(file, set) {
		s.mu.Unlock()

		return // an orphaned pass: the file has a set of its own now
	}

	held := s.unreadable[file]
	if full || held == nil {
		held = map[string]int64{}
	}

	for _, item := range got.items {
		if item.Unreadable {
			held[item.Key] = item.Updated
		} else {
			delete(held, item.Key)
		}
	}

	s.unreadable[file] = held
	count := len(held)
	change := s.broken.Observe(file, count, 0)

	s.mu.Unlock()

	logger := logctx.From(ctx)

	switch change {
	case storekit.LeftOutSame:
	case storekit.LeftOutCleared:
		logger.LogAttrs(ctx, slog.LevelInfo, "dynamodb file: every flag item can be read again", s.where(file)...)
	case storekit.LeftOutChanged:
		logger.LogAttrs(ctx, slog.LevelWarn,
			"dynamodb file: items whose definition JSON cannot hold are not read; the flags keep the definition held "+
				"(a flag with none held is absent)",
			append(s.where(file), slog.Int("items", count))...)
	}
}

// reportEmpty logs a file whose full read found no item at all, once, and the first read that finds items again. An
// empty partition is an empty file, which is what a flag source key of the old layout (a table name) turns into after
// an upgrade.
func (s *Store) reportEmpty(ctx context.Context, file string, set *deltaset.Set, got harvest) {
	none := len(got.items) == 0 && got.notFlag == 0

	s.mu.Lock()

	if !s.current(file, set) {
		s.mu.Unlock()

		return // an orphaned pass: the file has a set of its own now
	}

	was := s.empty[file]
	s.empty[file] = none
	s.mu.Unlock()

	logger := logctx.From(ctx)

	switch {
	case none && !was:
		logger.LogAttrs(ctx, slog.LevelWarn,
			"dynamodb file: the partition v1#<file> of the table holds no items, so the file is empty; if the flags "+
				"are in the table of an older layout, move them or change the setting table",
			s.where(file)...)
	case !none && was:
		logger.LogAttrs(ctx, slog.LevelInfo, "dynamodb file: the partition holds items", s.where(file)...)
	}
}
