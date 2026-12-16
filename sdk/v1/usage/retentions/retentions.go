// Package retentions holds what a usage writer announces about how long it keeps its data, and the port of a store that
// can tell it. Package usage re-exports both names with a type alias, so a caller imports only package usage.
package retentions

import (
	"context"
	"time"
)

// Note is how long the writer keeps what it writes, as the writer announced it. A duration of zero or less says
// the kind is off (for the last use: never pruned).
type Note struct {
	Hourly, Daily, LastUsed time.Duration
}

// Source is a store whose writer announces its retentions. The Valkey adapter is one.
// ok is false when the writer announced nothing; an error means the note could not be read.
type Source interface {
	Retentions(ctx context.Context) (found Note, ok bool, err error)
}
