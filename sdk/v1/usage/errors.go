package usage

import (
	"errors"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// Errors of the client and of the key-value stores, reachable from this package alone; test them with [errors.Is].
var (
	// ErrNilStore is returned by every call of a client that has no store: [New] given nil, or a zero [Client].
	ErrNilStore = errors.New("usage: nil store")
	// ErrUnavailable is returned, wrapped in [ErrStore], for a failure that is neither a reply of the server nor the
	// end of the context: a connection that was refused, broke or timed out. It is [store.ErrUnavailable], so the
	// Valkey and the Redis adapter return the same value.
	ErrUnavailable = store.ErrUnavailable
	// ErrReplied is returned, wrapped in [ErrStore], for an error that the server answered (NOPERM, WRONGTYPE,
	// MOVED); the code word follows in the text. It is [store.ErrReplied].
	ErrReplied = store.ErrReplied
	// ErrUnexpectedReply is returned, wrapped in [ErrStore], for an answer of the store that has not the shape of the
	// query. It is [store.ErrUnexpectedReply].
	ErrUnexpectedReply = store.ErrUnexpectedReply
	// ErrScanMoved is returned, wrapped in [ErrStore], by a page of the unused flags when writes to the store moved
	// the list under every attempt to read it. A retry may succeed; no page is returned that could skip a flag.
	ErrScanMoved = store.ErrScanMoved
)

// ReplyCode returns the code of the answer of the server that a failed call holds (a SQLSTATE for PostgreSQL, the
// code word for a key-value store), found through any wrapping, and false when the error holds none. It is
// [store.ReplyCode].
func ReplyCode(err error) (string, bool) { return store.ReplyCode(err) }
