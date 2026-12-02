package redisstore

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/controlplane"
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

	names := s.names(scanned, &req)

	if req.Token != "" {
		start, _ := slices.BinarySearch(names, req.Token)
		if start < len(names) && names[start] == req.Token {
			start++
		}

		names = names[start:]
	}

	next := ""

	if size := objectstore.PageSize(req.Limit); len(names) > size {
		names = names[:size]
		next = names[size-1]
	}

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

// names are the keys of a listing, sorted: the keys that a Get can read, and the flag files whose key is under the
// prefix, below the folder of the delimiter.
func (s *Store) names(scanned []string, req *objectstore.ListRequest) []string {
	seen := make(map[string]struct{}, len(scanned)+len(s.virtual))
	names := make([]string, 0, len(scanned)+len(s.virtual))

	keep := func(name string) {
		_, dup := seen[name]
		if dup || !strings.HasPrefix(name, req.Prefix) || !storekit.ValidCloudKey(name) ||
			(req.Delimiter != "" && strings.Contains(name[len(req.Prefix):], req.Delimiter)) {
			return
		}

		seen[name] = struct{}{}
		names = append(names, name)
	}

	for name := range s.virtual {
		keep(name)
	}

	for _, key := range scanned {
		keep(key)
	}

	slices.Sort(names)

	return names
}

// describe is the entry of a key: its marker and size come from its value.
func (s *Store) describe(ctx context.Context, name string) (objectstore.ListEntry, error) {
	value, err := s.object(ctx, name, controlplane.DefaultMaxObjectBytes)

	if errors.Is(err, objectstore.ErrTooLarge) {
		return objectstore.ListEntry{Key: name, Marker: oversize, Size: controlplane.DefaultMaxObjectBytes + 1}, nil
	}

	if err != nil {
		return objectstore.ListEntry{}, err
	}

	return objectstore.ListEntry{Key: name, Marker: hashOf(value), Size: int64(len(value))}, nil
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
