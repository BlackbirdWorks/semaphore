package objectstore

import (
	"context"
	"errors"
	"time"
)

// Failure reasons set by the stores of this package, and used by the reader in its status. The set is closed.
const (
	// ReasonError is a failure that may pass by itself: network, timeout, throttling, 5xx.
	ReasonError = "error"
	// ReasonTimeout is a request that ran into the request timeout of the reader.
	ReasonTimeout = "timeout"
	// ReasonLoading is a server that answered that it is still loading its dataset: a later read finds it ready. It is
	// not a timeout, whatever the deadline of the request.
	ReasonLoading = "loading"
	// ReasonChanging is a key whose value changed on every read the store made of it, until the store gave up: a hot
	// key, not a failing server. A later read, when the writer has paused, finds it steady.
	ReasonChanging = "changing"
	// ReasonDenied is a failure that a retry does not fix without a change of configuration: 403 and other
	// client errors.
	ReasonDenied = "denied"
)

// Sentinel results of an [ObjectStore] call. Every other failure is a [*FetchError].
var (
	// ErrNotModified is returned by a conditional Get whose ETag is still current. It is not a failure.
	ErrNotModified = errors.New("objectstore: not modified")
	// ErrNotFound is returned when the object does not exist.
	ErrNotFound = errors.New("objectstore: object not found")
	// ErrTooLarge is returned when the object is larger than the limit of the call. The store never buffers
	// more than limit bytes.
	ErrTooLarge = errors.New("objectstore: object too large")
)

// ErrInvalidConfig is matched by the error of a store that is built from a configuration it cannot use.
var ErrInvalidConfig = errors.New("objectstore: invalid config")

// Object is the content of one Get.
type Object struct {
	// Modified is the modification time the store reports for the object (an S3 or Azure LastModified, an HTTP
	// Last-Modified, the mtime of a file); zero when the store does not say. It is the same for every reader of the
	// store.
	Modified time.Time
	// ETag is the validator of the content as the store reports it; the reader sends it back on the next
	// conditional Get of the same key. It is not an integrity check.
	ETag string
	// Marker is the marker that a listing of the same store (see [ListEntry.Marker]) gives for exactly the bytes of
	// this result: taken from the answer of the Get itself, never from an earlier listing. The reader compares it with
	// the marker of a later listing to know that it holds the newest state; when they differ it reads again. A store
	// that has a [Lister] sets it; a store without one leaves it empty.
	Marker string
	// Bytes is the content, at most the limit of the call. The reader never changes it.
	Bytes []byte
}

// GetRequest is one Get. It is a struct so that it can grow without breaking the implementations.
type GetRequest struct {
	// Key is the key of the object.
	Key string
	// ETag makes the request conditional when not empty.
	ETag string
	// VersionID selects an object version when not empty.
	VersionID string
	// Limit is the largest body the store returns. It never returns, nor retains, more than Limit bytes of the
	// body, and it may read one byte past Limit to tell an object of exactly Limit bytes from a larger one. A
	// negative limit is a limit of zero: only an empty object is returned. Callers that know the size pass it,
	// so a store can allocate the buffer once.
	Limit int64
}

// ObjectStore is the seam between the reader and a backend. The conformance suite in the storetest package
// executes this contract; a store passes when storetest.Run passes on it.
//
// The contract in short:
//   - The ETag of a result describes exactly the bytes returned with it, differs when the bytes differ, and a
//     conditional Get that holds the current ETag is answered with [ErrNotModified] (and a zero [Object]). Equal
//     bytes need not give an equal ETag: a row version, a commit SHA or a generation number is a valid ETag.
//   - Get and List MUST return when their context ends, whatever the backend is doing: the polling lane waits for every
//     read of a pass, so a call that ignores its context holds the lane (and its pass bound) for as long as it
//     runs. A client that cannot be cancelled is given a deadline by the store itself, never left to run.
//   - A failed Get returns a zero [Object]. A Get that ended with its context returns an error that wraps the error
//     of the context: [context.Canceled] for a cancellation, [context.DeadlineExceeded] for a deadline. The store
//     ends a read when Done closes: Done is authoritative. A store may also use Deadline() to set a deadline on the
//     I/O it starts, but that is an optimisation: a store that copies Deadline() into a one-shot deadline must
//     still watch Done.
//   - A Get that starts after a write to the object has returned sees that write (read-after-write consistency).
//   - The size guarantee is the one of [GetRequest.Limit]: never a body of more than Limit bytes, though a store may
//     read one byte past it. When Limit is below the size of the object, the answer is [ErrTooLarge], or
//     [ErrNotModified] if the request is conditional with the current ETag and the store answers before it looks
//     at the size. Never a body.
//   - A negative Limit is a Limit of zero.
//   - The bytes returned are the caller's: a later write to the object never changes bytes already returned.
type ObjectStore interface {
	// Get fetches req.Key and returns a body of at most req.Limit bytes (it may read one byte past the limit to
	// detect an object that is larger, see [GetRequest.Limit]). With a non-empty req.ETag the request is
	// conditional and an unchanged object is answered with [ErrNotModified]. A missing object (or version) is
	// [ErrNotFound], a larger one [ErrTooLarge]. Any other failure is a [*FetchError]. Get honours ctx.
	Get(ctx context.Context, req GetRequest) (Object, error)

	// Close releases the client the store holds, within ctx: when ctx ends first it gives up waiting and the error
	// wraps the cause of ctx. A store that holds none returns nil (embed [NoLifecycle]). The owner of the store calls
	// it once, when it stops using the store; a Get after it may fail.
	Close(ctx context.Context) error

	// CloseIdleConnections closes the idle connections of the pool the store keeps, and does nothing for a store
	// without one (embed [NoLifecycle]). The owner calls it when it releases the store, before Close.
	CloseIdleConnections()
}

// FetchError is a failed Get that is neither [ErrNotModified], [ErrNotFound] nor [ErrTooLarge].
type FetchError struct {
	// Err is the cause. It may name the bucket or the key; the reader never logs or reports it, only Reason.
	Err error
	// Reason is the closed code the reader reports: one of the Reason constants of this package.
	Reason string
	// Retryable tells whether trying again can succeed without a change of configuration.
	Retryable bool
	// Throttled marks a throttling answer (429, SlowDown). The store only reports it; what the reader does with it is
	// up to the reader (today it counts as a failed pass).
	Throttled bool
	// Held marks the answer of a store that sent no request, as it keeps a wait that the server asked for before:
	// RetryAfter is what is left of it.
	Held bool
	// RetryAfter is the wait the backend asked for (an HTTP Retry-After), not capped; zero for none. The polling reader
	// starts no next pass before it. A store that must not be called again before a time (the github store after a rate
	// limit answer, the http and s3 stores after any asked wait) also enforces that itself, by answering at once without
	// a request.
	RetryAfter time.Duration
}

// Error implements error.
func (e *FetchError) Error() string {
	if e.Err == nil {
		return "objectstore: fetch failed: " + e.Reason
	}

	return "objectstore: fetch failed: " + e.Reason + ": " + e.Err.Error()
}

// Unwrap returns the cause.
func (e *FetchError) Unwrap() error { return e.Err }
