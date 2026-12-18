package valkeystore

import (
	"context"
	"errors"
	"maps"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
)

// oversize is the marker of a flag file that is larger than any object can be: it never equals a hash.
const oversize = "oversize"

// List implements [objectstore.Lister]: a SCAN of the prefix to its end, then one page of the sorted keys, with the
// value of each key of the page read for its marker and size. The token is the last key of the page before. Every call
// scans again, so a page is a view of the keys of its moment.
func (s *Store) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	if !storekit.ValidListPrefix("", req.Prefix) || (req.Delimiter != "" && req.Delimiter != "/") {
		return objectstore.ListPage{}, &objectstore.FetchError{
			Err: storekit.ErrCloudKeyRefused, Reason: objectstore.ReasonDenied,
		}
	}

	ctx, cancel := ctxwait.WithTimeoutUnbound(ctx, s.timeout)
	defer cancel()

	scanned, err := s.scan(ctx, req.Prefix)
	if err != nil {
		return objectstore.ListPage{}, err
	}

	names, next := storekit.ListPage(storekit.ListNames(scanned, s.virtual, &req), &req)

	entries, err := s.describeAll(ctx, names)
	if err != nil {
		return objectstore.ListPage{}, err
	}

	return objectstore.ListPage{Next: next, Entries: entries}, nil
}

// describeAll is the entries of names, in order, for each one that exists: the keys are read in batches (see
// [Store.describeKeys]) and a virtual flag file one by one, as a Get reads it.
func (s *Store) describeAll(ctx context.Context, names []string) ([]objectstore.ListEntry, error) {
	plain := make([]string, 0, len(names))

	for _, name := range names {
		if _, virtual := s.virtual[name]; !virtual {
			plain = append(plain, name)
		}
	}

	found, err := s.describeKeys(ctx, plain)
	if err != nil {
		return nil, err
	}

	entries := make([]objectstore.ListEntry, 0, len(names))

	for _, name := range names {
		if _, virtual := s.virtual[name]; !virtual {
			if entry, ok := found[name]; ok {
				entries = append(entries, entry)
			}

			continue
		}

		entry, descErr := s.describe(ctx, name)

		switch {
		case errors.Is(descErr, objectstore.ErrNotFound):
			continue
		case descErr != nil:
			return nil, descErr
		}

		entries = append(entries, entry)
	}

	return entries, nil
}

// describeKeys is the entries of the keys that exist and hold a string. For each batch of keys (at most 1000, one
// DoMulti each, so one batch of lengths and one of values is never unbounded) the lengths are asked first (STRLEN): a
// key longer than a flag file may be is marked oversize and not read, and the others are read with GETRANGE key 0
// <most a flag file may be>, so the server sends at most one byte more than that for a key. A value that grew in
// between is [ErrChanged]: the batch is asked again, as for a read.
func (s *Store) describeKeys(ctx context.Context, keys []string) (map[string]objectstore.ListEntry, error) {
	if len(keys) == 0 {
		return map[string]objectstore.ListEntry{}, nil
	}

	client, err := s.conn(ctx)
	if err != nil {
		return nil, err
	}

	found := make(map[string]objectstore.ListEntry, len(keys))

	for start := 0; start < len(keys); start += batchSize {
		batch := keys[start:min(start+batchSize, len(keys))]

		var part map[string]objectstore.ListEntry

		err = storekit.Reread(ctx, s.retries, s.backoff, func(err error) bool { return errors.Is(err, ErrChanged) },
			func() error {
				var readErr error

				part, readErr = describeBatch(ctx, client, batch)

				return readErr
			})
		if err != nil {
			if ctx.Err() != nil && errors.Is(err, context.Cause(ctx)) {
				return nil, classify(ctx, err) // the pause between two attempts ended with the context
			}

			return nil, exhausted(err)
		}

		maps.Copy(found, part)
	}

	return found, nil
}

// describeBatch is one attempt at the entries of a batch of keys.
func describeBatch(
	ctx context.Context, client valkey.Client, batch []string,
) (map[string]objectstore.ListEntry, error) {
	sizes, err := lengths(ctx, client, batch)
	if err != nil {
		return nil, err
	}

	part := make(map[string]objectstore.ListEntry, len(batch))

	for i, size := range sizes {
		if size > flagspec.DefaultMaxObjectBytes {
			part[batch[i]] = objectstore.ListEntry{
				Key: batch[i], Marker: oversize, Size: flagspec.DefaultMaxObjectBytes + 1,
			}
			sizes[i] = notString
		}
	}

	_, err = fetch(ctx, client, batch, sizes, func(int64) int64 { return flagspec.DefaultMaxObjectBytes },
		func(key string, value []byte) error {
			part[key] = objectstore.ListEntry{Key: key, Marker: storekit.ValueHash(value), Size: int64(len(value))}

			return nil
		})
	if err != nil {
		return nil, err
	}

	return part, nil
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

	return objectstore.ListEntry{Key: name, Marker: storekit.ValueHash(value), Size: int64(len(value))}, nil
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

	ctx, cancel := ctxwait.WithTimeoutUnbound(ctx, s.timeout)
	defer cancel()

	return s.describe(ctx, key)
}
