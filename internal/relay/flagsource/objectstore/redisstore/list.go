package redisstore

import (
	"context"
	"errors"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// oversize is the marker of a flag file that is larger than any object can be: it never equals a hash.
const oversize = "oversize"

// List implements [objectstore.Lister]: a SCAN of the prefix to its end, then one page of the sorted keys, with the
// value of each key of the page read for its marker and size. The token is the last key of the page before. Every call
// scans again, so a page is a view of the keys of its moment, and a key that is added or removed between two pages
// repeats no key and skips none that stayed.
func (s *Store) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	if !storekit.ValidListPrefix("", req.Prefix) || (req.Delimiter != "" && req.Delimiter != "/") {
		return objectstore.ListPage{}, &objectstore.FetchError{
			Err: storekit.ErrCloudKeyRefused, Reason: objectstore.ReasonDenied,
		}
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	scanned, err := s.scan(ctx, req.Prefix)
	if err != nil {
		return objectstore.ListPage{}, err
	}

	names, next := storekit.ListPage(storekit.ListNames(scanned, s.virtual, &req), &req)

	page := objectstore.ListPage{Next: next, Entries: make([]objectstore.ListEntry, 0, len(names))}

	for _, name := range names {
		entry, descErr := s.describe(ctx, name)

		switch {
		case errors.Is(descErr, objectstore.ErrNotFound):
			continue
		case descErr != nil:
			return objectstore.ListPage{}, descErr
		}

		page.Entries = append(page.Entries, entry)
	}

	return page, nil
}

// describe is the entry of a key: its marker and size come from its value.
func (s *Store) describe(ctx context.Context, name string) (objectstore.ListEntry, error) {
	value, err := s.content(ctx, name)

	if errors.Is(err, objectstore.ErrTooLarge) {
		return objectstore.ListEntry{Key: name, Marker: oversize, Size: flagspec.DefaultMaxObjectBytes + 1}, nil
	}

	if err != nil {
		return objectstore.ListEntry{}, err
	}

	return objectstore.ListEntry{Key: name, Marker: hashOf(value), Size: int64(len(value))}, nil
}

// content is the value of a key, or the flag file of a virtual one: the file a Get reads (the same pass, so a listing
// reads only what changed too).
func (s *Store) content(ctx context.Context, name string) ([]byte, error) {
	prefix, virtual := s.virtual[name]
	if !virtual {
		return s.object(ctx, name, flagspec.DefaultMaxObjectBytes)
	}

	obj, err := s.virtualFile(ctx, objectstore.GetRequest{Key: name, Limit: flagspec.DefaultMaxObjectBytes}, prefix)
	if err != nil {
		return nil, err
	}

	return obj.Bytes, nil
}

// CanHead implements [objectstore.Lister]: Head is a GET.
func (*Store) CanHead() bool { return true }

// Head implements [objectstore.Lister].
func (s *Store) Head(ctx context.Context, key string) (objectstore.ListEntry, error) {
	if !storekit.ValidCloudKey(key) {
		return objectstore.ListEntry{}, &objectstore.FetchError{
			Err: storekit.ErrCloudKeyRefused, Reason: objectstore.ReasonDenied,
		}
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	return s.describe(ctx, key)
}
