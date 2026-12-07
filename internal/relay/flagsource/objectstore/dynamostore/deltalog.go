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
func (s *DeltaStore) where(file string) []slog.Attr {
	return []slog.Attr{
		slog.String("connection", s.connection),
		slog.String("table", s.table),
		slog.String("file", file),
	}
}

// reportLeftOut logs what a full read left out of the file, once when it appears or when the count changes.
func (s *DeltaStore) reportLeftOut(ctx context.Context, file string, notFlag int) {
	logger := logctx.From(ctx)
	where := s.where(file)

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
