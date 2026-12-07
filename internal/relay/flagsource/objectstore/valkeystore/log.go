package valkeystore

import (
	"context"
	"log/slog"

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

// logSetState logs the changes of state of one pass, once each: the lines name the flag file (configuration) and
// counts; nothing of a key, a value or the server. state tells why a delta is not available when it just became so.
func logSetState(ctx context.Context, file string, trans deltaset.Transitions, state setState) {
	logger := logctx.From(ctx)
	where := slog.String("file", file)

	if trans.DeltaUnavailableEntered {
		switch state {
		case setRefused:
			logger.LogAttrs(
				ctx,
				slog.LevelError,
				"valkey flag file: the server refuses the commands that read the sorted set of the prefix (multi, exec, zcard, "+
					"zrangebyscore, time); every pass reads the whole file until the user may run them",
				where,
			)
		case setMissing, setFound:
			logger.LogAttrs(ctx, slog.LevelInfo,
				"valkey flag file: the prefix has no sorted set <prefix>:updated, so every pass reads the whole file; "+
					"a writer that keeps the set makes the passes read only what changed", where)
		}
	}

	if trans.DeltaUnavailableCleared {
		logger.LogAttrs(
			ctx,
			slog.LevelInfo,
			"valkey flag file: the sorted set works, passes read only what changed",
			where,
		)
	}

	if trans.WithoutUpdateAppeared {
		logger.LogAttrs(ctx, slog.LevelWarn,
			"valkey flag file: keys under the prefix have no member in the sorted set, so they have no update time; "+
				"every pass reads the whole file until the writer adds them", where)
	}

	if trans.WithoutUpdateCleared {
		logger.LogAttrs(ctx, slog.LevelInfo, "valkey flag file: every key has a member in the sorted set again", where)
	}

	if trans.EnteredUnreconciled {
		logger.LogAttrs(
			ctx,
			slog.LevelWarn,
			"valkey flag file: the sorted set and the keys differ (members with no key, or keys with no member); "+
				"the keys are served",
			where,
		)
	}

	if trans.LeftUnreconciled {
		logger.LogAttrs(ctx, slog.LevelInfo, "valkey flag file: the sorted set agrees with the keys again", where)
	}

	if trans.FutureAppeared {
		logger.LogAttrs(
			ctx,
			slog.LevelWarn,
			"valkey flag file: members have an update time in the future of the server clock; they are served but do not "+
				"move the sync mark",
			where,
		)
	}

	if trans.FutureCleared {
		logger.LogAttrs(
			ctx,
			slog.LevelInfo,
			"valkey flag file: no member has an update time in the future any more",
			where,
		)
	}
}
