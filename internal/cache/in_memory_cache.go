package cache

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

var (
	errFlag = errors.New("flag")
)

var _ Cache = (*InMemoryCache)(nil)

// InMemoryCache stores the flags in memory.
type InMemoryCache struct {
	// Flags are the flags by key. A flag of the map is shared by every reader: it must be treated
	// as read-only once it is in the map.
	Flags  map[string]*flagdef.InternalFlag
	// Service validates the flags that are added, and keeps the parses of their queries.
	Service *flagdef.Service
}

// NewInMemoryCache creates an empty cache, which validates its flags with svc.
func NewInMemoryCache(svc *flagdef.Service) *InMemoryCache {
	return &InMemoryCache{
		Flags:   map[string]*flagdef.InternalFlag{},
		Service: svc,
	}
}

// Copy returns a copy of the cache that holds the same flags.
func (fc *InMemoryCache) Copy(ctx context.Context) *InMemoryCache {
	inMemoryCache := NewInMemoryCache(fc.Service)
	for k, v := range fc.Flags {
		// the copy is deep, so it shares no rules or variations; IsValid (in addFlag) builds its precomputed state again
		inMemoryCache.addFlag(ctx, k, v.DeepCopy())
	}

	return inMemoryCache
}

// All returns a snapshot of the flags: every flag is a deep copy of the cached one, so the
// caller can keep the map and change its flags, at any depth, without affecting the cache.
// The copy is not free: the evaluations read the flags with getFlag or shared, which do not copy.
func (fc *InMemoryCache) All() map[string]flagdef.Flag {
	c := make(map[string]flagdef.Flag, len(fc.Flags))
	for key, val := range fc.Flags {
		c[key] = val.DeepCopy()
	}

	return c
}

// Init replaces the cached flags with the given flags.
func (fc *InMemoryCache) Init(ctx context.Context, flags map[string]dto.DTO) {
	cache := make(map[string]*flagdef.InternalFlag, len(flags))
	for key, flagDto := range flags {
		flagToAdd := flagDto.Convert()

		err := flagToAdd.IsValidContext(ctx, fc.Service)
		if err == nil {
			cache[key] = &flagToAdd
		} else {
			logctx.From(ctx).LogAttrs(ctx, slog.LevelError, "[cache] invalid configuration for flag",
				slog.String("key", key), slogkit.Err(err))
		}
	}

	fc.Flags = cache
}

func (fc *InMemoryCache) addFlag(ctx context.Context, key string, value *flagdef.InternalFlag) {
	err := value.IsValidContext(ctx, fc.Service)
	if err == nil {
		fc.Flags[key] = value
	} else {
		logctx.From(ctx).LogAttrs(ctx, slog.LevelError, "[cache] invalid configuration for flag",
			slog.String("key", key), slogkit.Err(err))
	}
}

// getFlag returns the shared cached flag, without copying it, to keep the evaluation lookup
// allocation-free. The caller must not modify it.
func (fc *InMemoryCache) getFlag(key string) (*flagdef.InternalFlag, error) {
	cachedFlag, ok := fc.Flags[key]
	if !ok {
		// callers expect a usable (empty) flag next to the error
		return &flagdef.InternalFlag{}, fmt.Errorf("%w [%v] does not exists", errFlag, key)
	}

	return cachedFlag, nil
}

// shared returns the flags of the cache without copying them. The caller must treat them as
// read-only and must not hand them to code that does not.
func (fc *InMemoryCache) shared() map[string]flagdef.Flag {
	c := make(map[string]flagdef.Flag, len(fc.Flags))
	for key, val := range fc.Flags {
		c[key] = val
	}

	return c
}
