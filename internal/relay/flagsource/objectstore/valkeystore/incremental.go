package valkeystore

import (
	"context"
	"fmt"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

// Stats is the state of the flag files the store holds, sorted by file: passes, items applied, whether the store clock
// was supplied, and whether the files are read in full at every pass (no sorted set, or its commands refused).
func (s *Store) Stats() []deltaset.KeyStats { return s.reader.Stats() }

// Retain keeps the state of the flag files of the keys and drops the state of every other file, so that a file that
// leaves the configuration is not held for good, and one that comes back starts with a full read. A key that is no
// flag file is ignored.
func (s *Store) Retain(keys []string) { s.reader.RetainMatching(keys, s.virtual) }

// virtualFile is one Get of a flag file; a pass that ends with its context is the failure of that context.
func (s *Store) virtualFile(
	ctx context.Context, req objectstore.GetRequest, prefix string,
) (objectstore.Object, error) {
	obj, err := s.reader.GetFlagFile(ctx, req, prefix, classify)
	if err != nil {
		return objectstore.Object{}, fmt.Errorf("read virtual file: %w", err)
	}

	return obj, nil
}
