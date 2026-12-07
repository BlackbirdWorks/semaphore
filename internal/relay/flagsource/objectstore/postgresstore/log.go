package postgresstore

import (
	"context"
	"log/slog"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const (
	msgNoColumn = "postgresql table: no timestamptz column " + UpdatedColumn + "; every pass reads the whole table. " +
		"To read only what changed add the column, its trigger and an index (see the PostgreSQL page)"
	msgNoTrigger = "postgresql table: the column " + UpdatedColumn +
		" has no enabled BEFORE INSERT OR UPDATE row trigger that sets it; every pass reads the whole table. " +
		"Add the trigger (see the PostgreSQL page)"
	msgReady = "postgresql table: reads only the rows changed since the last pass"
)

// where are the attributes that name the table of a line: configuration only, never a row.
func where(key storekit.PostgresKey) []slog.Attr {
	attrs := []slog.Attr{slog.String("table", key.Table)}
	if key.Schema != "" {
		attrs = append(attrs, slog.String("schema", key.Schema))
	}

	return attrs
}

// logCapability logs what a table offers, once for each change: INFO, for a table without the update column is how
// every existing deployment starts, and the table still works.
func logCapability(ctx context.Context, key storekit.PostgresKey, found capability) {
	logger := logctx.From(ctx)

	switch found {
	case capNoColumn:
		logger.LogAttrs(ctx, slog.LevelInfo, msgNoColumn, where(key)...)
	case capNoTrigger:
		logger.LogAttrs(ctx, slog.LevelInfo, msgNoTrigger, where(key)...)
	case capReady:
		logger.LogAttrs(ctx, slog.LevelInfo, msgReady, where(key)...)
	case capNoTable:
	}
}

// logColumn logs a column of the setting that the table does not have.
func (s *Store) logColumn(ctx context.Context, key storekit.PostgresKey) {
	logctx.From(ctx).LogAttrs(ctx, slog.LevelError, "postgresql table: a configured column is not in the table",
		append(where(key), slog.String("flagName", s.columns.FlagName), slog.String("config", s.columns.Config),
			slog.String("flagset", s.columns.Flagset))...)
}

// logTransitions logs the changes of state of one pass, once each. ready tells that the pass read with the update
// column: a table without it has no update times, which is not news.
func logTransitions(
	ctx context.Context, key storekit.PostgresKey, file string, res deltaset.Result, ready bool,
) {
	if !ready {
		return
	}

	logger := logctx.From(ctx)
	trans := res.Transitions

	attrs := append(where(key), slog.String("file", file))

	if trans.WithoutUpdateAppeared {
		logger.LogAttrs(
			ctx,
			slog.LevelWarn,
			"postgresql table: rows without an update time are served; every pass reads the whole table until they have one",
			attrs...)
	}

	if trans.WithoutUpdateCleared {
		logger.LogAttrs(ctx, slog.LevelInfo, "postgresql table: no row is without an update time any more", attrs...)
	}

	if trans.FutureAppeared {
		logger.LogAttrs(
			ctx,
			slog.LevelWarn,
			"postgresql table: rows have an update time in the future of the server clock; they are served but do not move "+
				"the sync mark",
			append(attrs, slog.Int("items", res.FutureItems))...)
	}

	if trans.FutureCleared {
		logger.LogAttrs(
			ctx,
			slog.LevelInfo,
			"postgresql table: no row has an update time in the future any more",
			attrs...)
	}

	if trans.EnteredUnreconciled {
		logger.LogAttrs(
			ctx,
			slog.LevelWarn,
			"postgresql table: the count of rows differs from the flags read; a hard delete is found by the next full read",
			attrs...)
	}

	if trans.LeftUnreconciled {
		logger.LogAttrs(
			ctx,
			slog.LevelInfo,
			"postgresql table: the count of rows agrees with the flags read again",
			attrs...)
	}
}

// reportLeftOut logs what a full read left out of the file, once when it appears or when a count changes. It names the
// table and counts; nothing of a row.
func (s *Store) reportLeftOut(ctx context.Context, file string, got *harvest) {
	logger := logctx.From(ctx)

	switch s.leftOut.Observe(file, got.notFlag, got.replaced) {
	case storekit.LeftOutSame:
		return
	case storekit.LeftOutCleared:
		logger.LogAttrs(
			ctx,
			slog.LevelInfo,
			"postgresql table: no rows are left out any more",
			slog.String("file", file),
		)

		return
	case storekit.LeftOutChanged:
	}

	if got.notFlag > 0 {
		logger.LogAttrs(ctx, slog.LevelError, "postgresql table: rows without a flag name are left out",
			slog.String("file", file), slog.Int("rows", got.notFlag))
	}

	if got.replaced > 0 {
		logger.LogAttrs(ctx, slog.LevelWarn,
			"postgresql table: a flag name is used by several rows, the definition that sorts last is used",
			slog.String("file", file), slog.Int("replaced", got.replaced))
	}
}

// reportUnreadable logs the flags whose config is no JSON object, once when their number changes. A delta lists only
// the rows it read: it adds the names it found unreadable and drops the names it read well; a full read replaces the
// list. The count is logged, never a name or a definition.
func (s *Store) reportUnreadable(ctx context.Context, file string, got *harvest, full bool) {
	s.mu.Lock()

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
		logger.LogAttrs(
			ctx,
			slog.LevelInfo,
			"postgresql table: every config can be read again",
			slog.String("file", file),
		)
	case storekit.LeftOutChanged:
		logger.LogAttrs(ctx, slog.LevelError,
			"postgresql table: rows whose config is no JSON object are not read; the flags keep the definition held "+
				"(a flag with none held is absent)",
			slog.String("file", file), slog.Int("rows", count))
	}
}
