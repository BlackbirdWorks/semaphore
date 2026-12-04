package notification

import (
	"context"
	"log/slog"

	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// keyField is the log attribute that carries the key of the flag.
const keyField = "key"

var _ notifier.Notifier = &LogNotifier{}

// LogNotifier is the notifier that the engine always has: it writes the flag changes to the logs.
type LogNotifier struct{}

// Notify writes the changes to the logger of ctx.
func (*LogNotifier) Notify(ctx context.Context, diff notifier.DiffCache) error {
	logger := logctx.From(ctx)

	for key := range diff.Deleted {
		logger.InfoContext(ctx, "flag removed", slog.String(keyField, key))
	}

	for key := range diff.Added {
		logger.InfoContext(ctx, "flag added", slog.String(keyField, key))
	}

	for key, flagDiff := range diff.Updated {
		if flagDiff.After.IsDisable() != flagDiff.Before.IsDisable() {
			if flagDiff.After.IsDisable() {
				// Flag is disabled
				logger.InfoContext(ctx, "flag is turned OFF", slog.String(keyField, key))

				continue
			}

			logger.InfoContext(ctx, "flag is turned ON", slog.String(keyField, key))

			continue
		}
		// key has changed in cache
		logger.InfoContext(ctx, "flag updated", slog.String(keyField, key))
	}

	return nil
}
