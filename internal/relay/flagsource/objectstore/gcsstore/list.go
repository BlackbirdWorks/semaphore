package gcsstore

import (
	"context"
	"fmt"
	"strconv"

	"cloud.google.com/go/storage"
	"google.golang.org/api/iterator"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

var _ objectstore.Lister = (*Store)(nil)

// marker is the change marker of an object: its generation, which changes with every write. The size is no part of it:
// for an object stored with Content-Encoding gzip the service decodes it on the way (decompressive transcoding), so the
// length of the body read is not the stored size that the listing gives, and the client reports no stored size for a
// read; a marker with the size would never be equal for such an object.
func marker(generation int64) string {
	return strconv.FormatInt(generation, 10)
}

// entryOf turns the attributes of an object into the entry of a listing, with its key below the prefix of the
// connection. It reports false for an object that a Get could not read.
func (s *Store) entryOf(attrs *storage.ObjectAttrs) (objectstore.ListEntry, bool) {
	key, ok := storekit.RelativeName(s.prefix, attrs.Name)
	if !ok {
		return objectstore.ListEntry{}, false
	}

	return objectstore.ListEntry{
		Key: key, Marker: marker(attrs.Generation), Size: attrs.Size,
		Modified: storekit.WholeSecond(attrs.Updated),
	}, true
}

// List implements [objectstore.Lister] with one objects.list request of the JSON API: the page has up to Limit keys
// (at most 1000) and its token is the page token of the service. The store has no Head: a missing bucket and a missing
// object are both a 404 of the metadata request that the library reports alike, and a listing of one key costs the same
// request and tells them apart. The marker of an entry is its generation and size. A
// folder placeholder (a name that ends in a slash) and the sub-folders of a delimited listing are no entries.
func (s *Store) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	if !storekit.ValidListPrefix(s.prefix, req.Prefix) {
		return objectstore.ListPage{}, &objectstore.FetchError{
			Err:    storekit.ErrCloudKeyRefused,
			Reason: objectstore.ReasonDenied,
		}
	}

	query := &storage.Query{
		Prefix: storekit.CloudListPrefix(s.prefix, req.Prefix), Delimiter: req.Delimiter,
		Projection: storage.ProjectionNoACL,
	}

	err := query.SetAttrSelection([]string{"Name", "Size", "Generation", "Updated"})
	if err != nil {
		return objectstore.ListPage{}, &objectstore.FetchError{Err: err, Reason: objectstore.ReasonDenied}
	}

	size := objectstore.PageSize(req.Limit)

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	var attrs []*storage.ObjectAttrs

	next, err := iterator.NewPager(s.bucket.Objects(ctx, query), size, req.Token).NextPage(&attrs)
	if err != nil {
		return objectstore.ListPage{}, classifyGCS(ctx, err, false)
	}

	page := objectstore.ListPage{Entries: make([]objectstore.ListEntry, 0, len(attrs)), Next: next}

	for _, one := range attrs {
		if entry, ok := s.entryOf(one); ok && one.Name != "" {
			page.Entries = append(page.Entries, entry)
		}
	}

	if next != "" {
		err = storekit.CheckNextToken(req.Token, next)
		if err != nil {
			return objectstore.ListPage{}, fmt.Errorf("list objects: %w", err)
		}
	}

	return page, nil
}
