package postgresstore

import (
	"context"
	"log/slog"
	"maps"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const (
	msgNoColumn = "postgresql table: no timestamptz column " + UpdatedColumn + "; every pass reads the whole table. " +
		"To read only what changed add the column, its trigger and an index (see the PostgreSQL page)"
	msgNoTrigger = "postgresql table: the column " + UpdatedColumn +
		" has no BEFORE INSERT OR UPDATE row trigger that sets it in normal operation (enabled, for every update, " +
		"without a column list or a WHEN condition); every pass reads the whole table. Add the trigger (see the " +
		"PostgreSQL page)"
	msgStandby = "postgresql table: the server is a hot standby, whose update times lag behind the primary; " +
		"every pass reads the whole table"
	msgReady = "postgresql table: reads only the rows changed since the last pass"
	msgStale = "postgresql table: a row changed and kept its update time, so the update times of this table " +
		"did not change with its content; every pass reads the whole table until a later check shows they do"
	msgDuplicates = "postgresql table: a flag name has several rows, so a changed row cannot tell which definition " +
		"wins; every pass reads the whole file until each flag name has one row"
	msgDuplicatesGone = "postgresql table: every flag name has one row again; reads only the rows changed since the " +
		"last pass"
	msgStaleGone = "postgresql table: the update times are kept current again; reads only the rows changed since " +
		"the last pass"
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
// every existing deployment starts, and the table still works; WARN when a table that read deltas lost what it needs.
func logCapability(ctx context.Context, key storekit.PostgresKey, before, found capability) {
	logger := logctx.From(ctx)
	level := slog.LevelInfo

	if before == capReady {
		level = slog.LevelWarn
	}

	switch found {
	case capNoColumn:
		logger.LogAttrs(ctx, level, msgNoColumn, where(key)...)
	case capNoTrigger:
		logger.LogAttrs(ctx, level, msgNoTrigger, where(key)...)
	case capStandby:
		logger.LogAttrs(ctx, level, msgStandby, where(key)...)
	case capReady:
		logger.LogAttrs(ctx, slog.LevelInfo, msgReady, where(key)...)
	case capNoTable:
	}
}

// logStale logs that a table is read in full at every pass because its update times are not kept current.
func logStale(ctx context.Context, key storekit.PostgresKey, file string) {
	logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn, msgStale, append(where(key), slog.String("file", file))...)
}

// logStaleGone logs that the update times are trusted again.
func logStaleGone(ctx context.Context, key storekit.PostgresKey, file string) {
	logctx.From(ctx).LogAttrs(ctx, slog.LevelInfo, msgStaleGone, append(where(key), slog.String("file", file))...)
}

// logDuplicates logs that a flag name has several rows in the file (every pass then reads the whole file) and that it
// has not any more. It names the table and the file, nothing of a row.
func logDuplicates(ctx context.Context, key storekit.PostgresKey, file string, now bool) {
	logger := logctx.From(ctx)

	if now {
		logger.LogAttrs(ctx, slog.LevelWarn, msgDuplicates, append(where(key), slog.String("file", file))...)

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, msgDuplicatesGone, append(where(key), slog.String("file", file))...)
}

// logColumn logs a column of the setting that the table does not have.
func (s *Store) logColumn(ctx context.Context, key storekit.PostgresKey) {
	logctx.From(ctx).LogAttrs(ctx, slog.LevelError, "postgresql table: a configured column is not in the table",
		append(where(key), slog.String("flagName", s.columns.FlagName), slog.String("config", s.columns.Config),
			slog.String("flagset", s.columns.Flagset))...)
}

// logChanges logs the changes of state of one pass that read with the update column, once each. A table without it has
// no update times, which is not news.
func logChanges(ctx context.Context, key storekit.PostgresKey, file string, res deltaset.Result) {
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

	if trans.LaggingEntered {
		logger.LogAttrs(
			ctx,
			slog.LevelWarn,
			"postgresql table: the server answered with older data than the relay holds (a replica that lags); the rows "+
				"held stay served until it has caught up or the grace has passed",
			attrs...)
	}

	if trans.LaggingLeft {
		logger.LogAttrs(
			ctx,
			slog.LevelInfo,
			"postgresql table: the server answers with the state held or a newer one again",
			attrs...)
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
func (s *Store) reportLeftOut(ctx context.Context, key storekit.PostgresKey, file string, got *harvest) {
	logger := logctx.From(ctx)

	attrs := append(where(key), slog.String("file", file))

	switch s.leftOut.Observe(file, got.notFlag, got.replaced) {
	case storekit.LeftOutSame:
		return
	case storekit.LeftOutCleared:
		logger.LogAttrs(
			ctx,
			slog.LevelInfo,
			"postgresql table: no rows are left out any more",
			attrs...,
		)

		return
	case storekit.LeftOutChanged:
	}

	if got.notFlag > 0 {
		logger.LogAttrs(ctx, slog.LevelError, "postgresql table: rows without a flag name are left out",
			append(attrs, slog.Int("rows", got.notFlag))...)
	}

	if got.replaced > 0 {
		logger.LogAttrs(ctx, slog.LevelWarn,
			"postgresql table: a flag name is used by several rows, the definition that sorts last is used",
			append(attrs, slog.Int("replaced", got.replaced))...)
	}
}

// nextUnreadable is the flag names of a file whose config is no JSON object, with the update time they were found at,
// after the read: a delta lists only the rows it read, so it adds the names it found unreadable and drops the names it
// read well; a full read replaces the list.
func (s *Store) nextUnreadable(file string, got *harvest, full bool) map[string]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()

	held := map[string]int64{}
	if !full {
		maps.Copy(held, s.unreadable[file])
	}

	for _, item := range got.items {
		if item.Unreadable {
			held[item.Key] = item.Updated
		} else {
			delete(held, item.Key)
		}
	}

	return held
}

// reportUnreadable keeps the flags whose config is no JSON object and logs them once when their number changes. The
// count is logged, never a name or a definition.
func (s *Store) reportUnreadable(ctx context.Context, key storekit.PostgresKey, file string, next map[string]int64) {
	s.mu.Lock()
	s.unreadable[file] = next
	change := s.broken.Observe(file, len(next), 0)
	s.mu.Unlock()

	logger := logctx.From(ctx)

	attrs := append(where(key), slog.String("file", file))

	switch change {
	case storekit.LeftOutSame:
	case storekit.LeftOutCleared:
		logger.LogAttrs(ctx, slog.LevelInfo, "postgresql table: every config can be read again", attrs...)
	case storekit.LeftOutChanged:
		logger.LogAttrs(ctx, slog.LevelError,
			"postgresql table: rows whose config is no JSON object are not read; the flags keep the definition held "+
				"(a flag with none held is absent)",
			append(attrs, slog.Int("rows", len(next)))...)
	}
}
