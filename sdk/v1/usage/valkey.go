package usage

import (
	"errors"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkeystore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/layout"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// Errors of the Valkey client, reachable from this package alone; test them with [errors.Is].
var (
	// ErrNilStore is returned by every call of a client that has no store: [New] given nil, or a zero [Client].
	ErrNilStore = errors.New("usage: nil store")
	// ErrNilClient is returned by every call of a client that [NewValkey] got a nil Valkey client for.
	ErrNilClient = valkeystore.ErrNilClient
	// ErrBadPrefix is returned by every call of a client that [NewValkey] got a key prefix with a brace for.
	ErrBadPrefix = layout.ErrBadPrefix
	// ErrUnavailable is returned, wrapped in [ErrStore], for a failure that is neither a reply of the server nor the
	// end of the context: a connection that was refused, broke or timed out. It is [store.ErrUnavailable], so the
	// Valkey and the Redis adapter return the same value.
	ErrUnavailable = store.ErrUnavailable
	// ErrReplied is returned, wrapped in [ErrStore], for an error that the server answered (NOPERM, WRONGTYPE,
	// MOVED); the code word follows in the text. It is [store.ErrReplied].
	ErrReplied = store.ErrReplied
	// ErrUnexpectedReply is returned for a Valkey answer that has not the shape of the command. It is wrapped in
	// [ErrStore] too.
	ErrUnexpectedReply = store.ErrUnexpectedReply
	// ErrScanMoved is returned, wrapped in [ErrStore], by a page of the unused flags when writes to the store moved
	// the list under every attempt to read it. A retry may succeed; no page is returned that could skip a flag.
	ErrScanMoved = store.ErrScanMoved
)

// NewValkey returns a client that reads what the relay's valkey usage exporter wrote, with the caller's Valkey client
// (which it never closes). It is [New] on the adapter of package adapters/valkeystore. A nil client or a bad key prefix
// is not a panic: every call of the returned client fails with [ErrNilClient] or [ErrBadPrefix], not wrapped in
// [ErrStore] (a programming error is not retried).
func NewValkey(client valkey.Client, opts ...ValkeyOption) *Client {
	cfg := &config{now: time.Now}

	for _, opt := range opts {
		if opt != nil {
			opt.applyValkey(cfg)
		}
	}

	adapter, err := valkeystore.New(client, cfg.prefix)
	if err != nil {
		out := build(nil, cfg)
		out.setup = err

		return out
	}

	return build(adapter, cfg)
}

// ReplyCode returns the code of the answer of the server that a failed call holds (a SQLSTATE for PostgreSQL, the
// code word for a key-value store), found through any wrapping, and false when the error holds none. It is
// [store.ReplyCode].
func ReplyCode(err error) (string, bool) { return store.ReplyCode(err) }
