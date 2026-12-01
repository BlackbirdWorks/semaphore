package manifestreader

import (
	"context"
	"time"
)

// ListRequest is one List: one page of a listing. It is a struct so that it can grow without breaking the
// implementations.
type ListRequest struct {
	// Prefix is the key prefix whose keys are listed, below the root of the connection, with every key below it
	// (a slash is only a character). Empty lists the whole connection.
	Prefix string
	// Token is where the page starts: empty for the first page, otherwise the Next of the page before it. A caller
	// that lost a page (a request limit refused it) asks again with the token of the last page it got.
	Token string
	// Limit is the largest number of entries of the page. Zero or negative means the largest page the store has: 1000.
	Limit int
}

// MaxPage is the largest page of a listing.
const MaxPage = 1000

// ListEntry is one key of a listing.
type ListEntry struct {
	// Modified is the modification time the store reports (an S3 LastModified, the mtime of a file); zero when the
	// store does not say. It is the same for every reader of the store.
	Modified time.Time
	// Key is the absolute key, the one a Get takes.
	Key string
	// Marker changes when the object changes (an S3 ETag, or the size and modification time of a file). Equal
	// markers of two listings mean an unchanged object. It is not the ETag of [Object] for every store: it is only
	// compared with the marker of an earlier listing of the same store.
	Marker string
	// Size is the size in bytes the store reports.
	Size int64
}

// ListPage is the answer of one List: the entries of the page, sorted by key, and where the next page starts.
type ListPage struct {
	// Next is the token of the next page; empty when this was the last page.
	Next string
	// Entries are the keys of the page.
	Entries []ListEntry
}

// Lister is the optional second capability of a store: the listing of the keys under a prefix. A store that cannot
// list (http, Google, Azure) has no Lister: the caller is told by the connection layer, never by a type assertion
// on the [ObjectStore]. The conformance of a Lister is the one of its tests: the pages together are all the keys under
// the prefix, sorted by key, each with the marker of the moment of the listing, and a page never has more than Limit
// entries.
type Lister interface {
	// List lists one page of the keys under req.Prefix, sorted by key. The cost of a page on S3 is one ListObjectsV2
	// request. A missing prefix is an empty listing. Failures are a [*FetchError], like for Get.
	List(ctx context.Context, req ListRequest) (ListPage, error)
}
