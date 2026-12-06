package service

import (
	"context"
	"errors"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

var (
	// ErrNoUsageStore says that no exporter of the configuration writes usage to a store.
	ErrNoUsageStore = errors.New("no exporter writes usage to a store")
	// ErrUnknownUsageStore says that the named entry does not write usage to a store.
	ErrUnknownUsageStore = errors.New("no exporter of that name writes usage to a store")
)

// UsageReaders gives the admin API the readers of the usage stores of the exporters.
type UsageReaders interface {
	// UsageReader returns the reader of the entry with the name, and the name; the empty name is the first entry by
	// name. The error wraps [ErrNoUsageStore], [ErrUnknownUsageStore] or [usage.ErrStore].
	UsageReader(ctx context.Context, name string) (*usage.Client, string, error)
	// UsageKind returns the exporter kind of the entry with the resolved name, and "" for a name that is not one.
	UsageKind(name string) string
}

// UsageReplyKey is the key of the log attribute that holds the reply code of a usage store of the exporter kind: the
// SQLSTATE of PostgreSQL, the numeric error code of MongoDB, the code word of a Redis-compatible store.
func UsageReplyKey(kind string) string {
	switch kind {
	case "postgresql":
		return "sqlstate"
	case "mongodb":
		return "mongocode"
	default:
		return "reply"
	}
}

// FlagKeyLister lists the flags of the flag sets that are loaded.
type FlagKeyLister interface {
	// FlagKeys returns the sorted keys of the flags of the flag set, and false when no flag set has the name.
	FlagKeys(flagSet string) ([]string, bool)
}
