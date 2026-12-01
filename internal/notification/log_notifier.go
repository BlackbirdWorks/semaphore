package notification

import (
	"log/slog"

	"github.com/blackbirdworks/semaphore/notifier"
)

// keyField is the log attribute that carries the key of the flag.
const keyField = "key"

var _ notifier.Notifier = &LogNotifier{}

// LogNotifier is the notifier that the engine always has: it writes the flag changes to the logs.
type LogNotifier struct {
	Logger *slog.Logger
}

// Notify is the notifying all the changes to the notifier.
func (c *LogNotifier) Notify(diff notifier.DiffCache) error {
	for key := range diff.Deleted {
		c.Logger.Info("flag removed", slog.String(keyField, key))
	}

	for key := range diff.Added {
		c.Logger.Info("flag added", slog.String(keyField, key))
	}

	for key, flagDiff := range diff.Updated {
		if flagDiff.After.IsDisable() != flagDiff.Before.IsDisable() {
			if flagDiff.After.IsDisable() {
				// Flag is disabled
				c.Logger.Info("flag is turned OFF", slog.String(keyField, key))

				continue
			}

			c.Logger.Info("flag is turned ON", slog.String(keyField, key))

			continue
		}
		// key has changed in cache
		c.Logger.Info("flag updated", slog.String(keyField, key))
	}

	return nil
}
