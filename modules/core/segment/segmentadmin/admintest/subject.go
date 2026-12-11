package admintest

import (
	"context"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
)

// SeedFunc puts members in a set, as the data of a test: it is not a method of the store, which has no such write.
// ttl above zero sets the expiry of the key. It returns how many members were new.
type SeedFunc func(ctx context.Context, key string, members []string, ttl time.Duration) (int64, error)

// UnseedFunc takes members out of a set, as the data of a test; it returns how many were there.
type UnseedFunc func(ctx context.Context, key string, members []string) (int64, error)

// Subject is a store under test and the two ways that its test has to put data in the server behind it.
type Subject struct {
	segmentadmin.Store

	seed   SeedFunc
	unseed UnseedFunc
}

// NewSubject makes a subject of a store and the functions that write test data in its server (the client of the
// server, never the store).
func NewSubject(store segmentadmin.Store, seed SeedFunc, unseed UnseedFunc) *Subject {
	return &Subject{Store: store, seed: seed, unseed: unseed}
}

// Seed puts members in a set of the server.
func (s *Subject) Seed(ctx context.Context, key string, members []string, ttl time.Duration) (int64, error) {
	return s.seed(ctx, key, members, ttl)
}

// Unseed takes members out of a set of the server.
func (s *Subject) Unseed(ctx context.Context, key string, members []string) (int64, error) {
	return s.unseed(ctx, key, members)
}
