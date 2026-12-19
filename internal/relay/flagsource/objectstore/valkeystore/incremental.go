package valkeystore

import (
	"context"
	"errors"
	"fmt"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
)

// source is the client of the store as the reader of the flag files sees it.
type source struct{ store *Store }

var _ keysync.Source = source{}

func (s source) Probe(ctx context.Context, prefix string, since int64) (keysync.Snapshot, error) {
	return s.store.probe(ctx, prefix, since)
}

func (s source) Scan(ctx context.Context, prefix string) ([]string, error) {
	return s.store.scan(ctx, prefix)
}

func (s source) Values(
	ctx context.Context, keys []string, limit int64, visit func(key string, value []byte) error,
) error {
	return s.store.values(ctx, keys, limit, visit)
}

// Stats is the state of the flag files the store holds, sorted by file: passes, items applied, whether the store clock
// was supplied, and whether the files are read in full at every pass (no sorted set, or its commands refused).
func (s *Store) Stats() []deltaset.KeyStats { return s.reader.Stats() }

// Retain keeps the state of the flag files of the keys and drops the state of every other file, so that a file that
// leaves the configuration is not held for good, and one that comes back starts with a full read. A key that is no
// flag file is ignored.
func (s *Store) Retain(keys []string) {
	files := make([]string, 0, len(keys))

	for _, key := range keys {
		if _, virtual := s.virtual[key]; virtual {
			files = append(files, key)
		}
	}

	s.reader.Retain(files)
}

// virtualFile is one Get of a flag file; a pass that ends with its context is the failure of that context.
func (s *Store) virtualFile(
	ctx context.Context, req objectstore.GetRequest, prefix string,
) (objectstore.Object, error) {
	obj, err := s.reader.Get(ctx, req, prefix)
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return objectstore.Object{}, classify(ctx, err)
		}

		return objectstore.Object{}, fmt.Errorf("flag file: %w", err)
	}

	return obj, nil
}
