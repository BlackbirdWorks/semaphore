package cache

import (
	"context"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// Cache is the interface to represent a cache in the system.
type Cache interface {
	// addFlag add a flag in the cache
	addFlag(ctx context.Context, key string, value *flagdef.InternalFlag)

	// getFlag get a specific flag by the flag key
	getFlag(key string) (*flagdef.InternalFlag, error)

	// Copy return a copy version of the cache.
	Copy(ctx context.Context) *InMemoryCache

	// All return the complete list of the flags, as deep copies the caller is free to change.
	All() map[string]flagdef.Flag

	// shared returns the complete list of the flags without copying them: they are read-only.
	shared() map[string]flagdef.Flag

	// Init allow to initialize the cache with a collection of flags.
	Init(ctx context.Context, flags map[string]dto.DTO)
}
