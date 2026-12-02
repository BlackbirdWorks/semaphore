package configmapstore

import (
	"context"
	"slices"
	"sort"
	"strings"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
)

// entry is the listing entry of a value.
func (c *configMap) entry(key string, value []byte) objectstore.ListEntry {
	return objectstore.ListEntry{
		Key: key, Marker: hashOf(value), Size: int64(len(value)),
		Modified: storekit.WholeSecond(c.Metadata.Created),
	}
}

// List implements [objectstore.Lister] with one request for the ConfigMap: the keys of its data that start with the
// prefix, sorted. The token of a page is the last key of the page before it, so a key that is written between two
// pages is never listed twice. A key that no Get could read (not a clean relative key) is no entry.
func (s *Store) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	if !storekit.ValidListPrefix("", req.Prefix) {
		return objectstore.ListPage{}, &objectstore.FetchError{
			Err: storekit.ErrCloudKeyRefused, Reason: objectstore.ReasonDenied,
		}
	}

	doc, err := s.fetch(ctx)
	if err != nil {
		return objectstore.ListPage{}, err
	}

	var entries []objectstore.ListEntry

	doc.each(func(key string, value []byte) {
		rest, found := strings.CutPrefix(key, req.Prefix)
		if !found || !storekit.ValidCloudKey(key) || req.Delimiter != "" && strings.Contains(rest, req.Delimiter) {
			return
		}

		entries = append(entries, doc.entry(key, value))
	})

	slices.SortFunc(entries, func(a, b objectstore.ListEntry) int { return strings.Compare(a.Key, b.Key) })

	// the first entry after the token
	entries = entries[sort.Search(len(entries), func(i int) bool { return entries[i].Key > req.Token }):]

	size := objectstore.PageSize(req.Limit)
	if len(entries) <= size {
		return objectstore.ListPage{Entries: entries}, nil
	}

	return objectstore.ListPage{Entries: entries[:size], Next: entries[size-1].Key}, nil
}

// CanHead implements [objectstore.Lister]: the ConfigMap describes every key with the one request it takes to read one.
func (*Store) CanHead() bool { return true }

// Head implements [objectstore.Lister]: the entry a listing gives for the key, from one request for the ConfigMap.
func (s *Store) Head(ctx context.Context, key string) (objectstore.ListEntry, error) {
	if !storekit.ValidCloudKey(key) {
		return objectstore.ListEntry{}, &objectstore.FetchError{
			Err: storekit.ErrCloudKeyRefused, Reason: objectstore.ReasonDenied,
		}
	}

	doc, err := s.fetch(ctx)
	if err != nil {
		return objectstore.ListEntry{}, err
	}

	value, ok := doc.value(key)
	if !ok {
		return objectstore.ListEntry{}, objectstore.ErrNotFound
	}

	return doc.entry(key, value), nil
}
