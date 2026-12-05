package usage

import (
	"context"
	"time"

	"github.com/valkey-io/valkey-go"

	valkeystore "github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkey"
)

// NewValkey returns a client that reads what the relay's valkey usage exporter wrote, with the caller's Valkey client
// (which it never closes). It is [New] on the adapter of package adapters/valkey. A nil client or a bad key prefix
// is not a panic: every call of the returned client fails with the error ([valkeystore.ErrNilClient],
// layout.ErrBadPrefix).
func NewValkey(client valkey.Client, opts ...Option) *Client {
	cfg := newConfig(opts)

	adapter, err := valkeystore.New(client, cfg.prefix)
	if err != nil {
		return New(failing{err: err}, opts...)
	}

	return New(adapter, opts...)
}

// failing is the store of a client that could not be built: every call returns the error.
type failing struct{ err error }

func (f failing) Counts(context.Context, string, Resolution, time.Time, time.Time, []string) ([]KeySeries, error) {
	return nil, f.err
}

func (f failing) LastUsed(context.Context, string, []string) ([]KeyLastUsed, error) {
	return nil, f.err
}

func (f failing) Scan(context.Context, string, time.Time, Page) (KeyPage, error) {
	return KeyPage{}, f.err
}
