package manifestreader

import (
	"context"
	"errors"
)

// ErrTooManyKeys is returned by a [Lister] whose prefix holds more keys than the limit of the call.
var ErrTooManyKeys = errors.New("manifestreader: too many keys under the prefix")

// ListRequest is one List. It is a struct so that it can grow without breaking the implementations.
type ListRequest struct {
	// Prefix is the key prefix whose keys are listed, below the root of the connection, with every key below it
	// (a slash is only a character). Empty lists the whole connection.
	Prefix string
	// Limit is the largest number of entries returned; more is [ErrTooManyKeys]. Zero or negative means no entry
	// may be returned.
	Limit int
}

// ListEntry is one key of a listing.
type ListEntry struct {
	// Key is the absolute key, the one a Get takes.
	Key string
	// Marker changes when the object changes (an S3 ETag, or the size and modification time of a file). Equal
	// markers of two listings mean an unchanged object. It is not the ETag of [Object] for every store: it is only
	// compared with the marker of an earlier listing of the same store.
	Marker string
	// Size is the size in bytes the store reports.
	Size int64
}

// Lister is the optional second capability of a store: the listing of the keys under a prefix. A store that cannot
// list (http, Google, Azure) has no Lister: the caller is told by the connection layer, never by a type assertion
// on the [ObjectStore]. The conformance of a Lister is the one of its tests: the entries are all the keys under the
// prefix, sorted by key, each with the marker of the moment of the listing, and the call never returns more than
// Limit entries.
type Lister interface {
	// List lists the keys under req.Prefix, sorted by key. It pages internally: the cost of a listing of n keys on S3
	// is ceil(n/1000) ListObjectsV2 requests, at least one. A missing prefix is an empty listing. Failures are a
	// [*FetchError], like for Get.
	List(ctx context.Context, req ListRequest) ([]ListEntry, error)
}
