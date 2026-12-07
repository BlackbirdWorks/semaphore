package dynamostore

import (
	"context"
	"log/slog"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// logTransitions logs the changes of state of one pass, once each: the lines name the connection, the table and the
// file (configuration), and count; nothing of an item.
func (s *DeltaStore) logTransitions(ctx context.Context, file string, res deltaset.Result) {
	logger := logctx.From(ctx)
	tr := res.Transitions
	where := []slog.Attr{slog.String("connection", s.connection), slog.String("table", s.table), slog.String("file", file)}

	emit := func(level slog.Level, msg string, extra ...slog.Attr) {
		logger.LogAttrs(ctx, level, msg, append(where, extra...)...)
	}

	if tr.WithoutUpdateAppeared {
		emit(slog.LevelWarn, "dynamodb file: items without an update time are served; every pass reads the whole file "+
			"until they have one")
	}

	if tr.WithoutUpdateCleared {
		emit(slog.LevelInfo, "dynamodb file: no item is without an update time any more")
	}

	if tr.FutureAppeared {
		emit(slog.LevelWarn, "dynamodb file: items have an update time in the future of the store clock; they are served "+
			"but do not move the sync mark", slog.Int("items", res.FutureItems))
	}

	if tr.FutureCleared {
		emit(slog.LevelInfo, "dynamodb file: no item has an update time in the future any more")
	}

	if tr.StoreNowLost {
		emit(slog.LevelWarn, "dynamodb file: the answers carry no usable Date header; a far-future update time cannot be told")
	}
}

// reportLeftOut logs what a full read left out of the file, once when it appears or when the count changes.
func (s *DeltaStore) reportLeftOut(ctx context.Context, file string, notFlag int) {
	logger := logctx.From(ctx)
	where := []slog.Attr{slog.String("connection", s.connection), slog.String("table", s.table), slog.String("file", file)}

	switch s.leftOut.Observe(file, notFlag, 0) {
	case storekit.LeftOutSame:
	case storekit.LeftOutCleared:
		logger.LogAttrs(ctx, slog.LevelInfo, "dynamodb file: no items are left out any more", where...)
	case storekit.LeftOutChanged:
		logger.LogAttrs(ctx, slog.LevelError,
			"dynamodb file: items that are no flag of the file, or whose definition JSON cannot hold, are left out",
			append(where, slog.Int("items", notFlag))...)
	}
}
