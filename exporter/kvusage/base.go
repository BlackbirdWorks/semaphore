package kvusage

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/blackbirdworks/semaphore/exporter"
)

// Base embeds the shared lazy [Engine] lifecycle and observability methods for KV usage exporters.
// The zero value is ready to use; do not copy after first use.
type Base struct {
	eng atomic.Pointer[Engine]
}

// Dropped returns the sum of counts lost for good due to permanent refusals or retry limits.
func (b *Base) Dropped() int64 { return b.engine().Dropped() }

// MarkerRefused reports whether the server currently refuses delivery marker commands (SET, GET).
func (b *Base) MarkerRefused() bool { return b.engine().MarkerRefused() }

// RoundTrips returns the number of round trips made to the store since this exporter was built.
func (b *Base) RoundTrips() int64 { return b.engine().RoundTrips() }

// ReadOnly reports whether the server answered the last write with READONLY.
func (b *Base) ReadOnly() bool { return b.engine().ReadOnly() }

// Remembered returns the number of records remembered as written after a failed flush.
func (b *Base) Remembered() int { return b.engine().Remembered() }

// IsBulk reports true: the records are written once for each flush.
func (*Base) IsBulk() bool { return true }

// Close closes the client, if one was made. Subsequent exports fail with the configured ErrClosed error.
func (b *Base) Close() error {
	err := b.engine().Close()
	if err != nil {
		return fmt.Errorf("close usage engine: %w", err)
	}

	return nil
}

// ExportWith exports events using cfg through the lazily initialized [Engine].
func (b *Base) ExportWith(ctx context.Context, cfg *Config, events []exporter.ExportableEvent) error {
	return b.engine().Export(ctx, cfg, events)
}

func (b *Base) engine() *Engine {
	if eng := b.eng.Load(); eng != nil {
		return eng
	}

	created := New()
	if b.eng.CompareAndSwap(nil, created) {
		return created
	}

	return b.eng.Load()
}
