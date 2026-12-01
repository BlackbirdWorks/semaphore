package cache

import (
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/pelletier/go-toml/v2"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/notification"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
)

var (
	errImpossibleToReadThe = errors.New("impossible to read the flag before the initialisation")
)

var _ Manager = (*ManagerImpl)(nil)

// Manager caches the flag configurations and gives access to the flags.
type Manager interface {
	UpdateCache(newFlags map[string]dto.DTO, log *slog.Logger, notifyChanges bool) error
	Close()
	GetFlag(key string) (*flagdef.InternalFlag, error)
	// AllFlags returns a snapshot of the flags that the caller is free to change.
	AllFlags() (map[string]flagdef.Flag, error)
	// AllFlagsReadOnly returns the flags of the cache without copying them (cheap): the caller must only
	// read them, and must not keep them or hand them to code that does not.
	AllFlagsReadOnly() (map[string]flagdef.Flag, error)
	GetLatestUpdateDate() time.Time
}

// ManagerImpl is the default Manager implementation, which keeps the flags in memory.
//
//nolint:govet // fieldalignment: the original order is 3-5% faster on GetFlag (cache-line layout, measured)
type ManagerImpl struct {
	// inMemoryCache is the current flag cache: it is replaced as a whole by UpdateCache, so the
	// evaluations read it without taking any lock (nil when the manager is closed).
	inMemoryCache atomic.Pointer[InMemoryCache]
	// mutex protects latestUpdate and serializes the writers of inMemoryCache.
	mutex                           sync.RWMutex
	notificationService             notification.Service
	latestUpdate                    time.Time
	logger                          *slog.Logger
	persistentFlagConfigurationFile string
	// persistWg tracks the in-flight PersistCache goroutines.
	persistWg sync.WaitGroup
	// service validates the flags that are loaded, and owns the parses of their queries.
	service *flagdef.Service
}

// Option customizes the ManagerImpl that New creates.
type Option func(*ManagerImpl)

// WithService makes the manager validate its flags with svc, which the caller owns (and closes).
// By default the manager creates a Service of its own.
func WithService(svc *flagdef.Service) Option {
	return func(m *ManagerImpl) { m.service = svc }
}

// New returns a cache manager configured with the given options.
func New(
	notificationService notification.Service,
	persistentFlagConfigurationFile string,
	logger *slog.Logger,
	opts ...Option,
) *ManagerImpl {
	logger = nilguard.LoggerOrDiscard(logger)

	mgr := &ManagerImpl{
		logger:                          logger,
		mutex:                           sync.RWMutex{},
		notificationService:             notificationService,
		persistentFlagConfigurationFile: persistentFlagConfigurationFile,
	}
	for _, opt := range opts {
		opt(mgr)
	}

	if mgr.service == nil {
		mgr.service = flagdef.NewService()
	}

	mgr.inMemoryCache.Store(NewInMemoryCache(mgr.service, logger))

	return mgr
}

// ConvertToFlagStruct converts the flag configuration DTOs to internal flags.
func ConvertToFlagStruct(
	loadedFlags []byte,
	fileFormat string,
) (map[string]dto.DTO, error) {
	var (
		newFlags map[string]dto.DTO
		err      error
	)

	switch strings.ToLower(fileFormat) {
	case "toml":
		err = toml.Unmarshal(loadedFlags, &newFlags)
	case "json":
		err = json.Unmarshal(loadedFlags, &newFlags)
	default:
		// default unmarshaller is YAML
		err = yaml.Unmarshal(loadedFlags, &newFlags)
	}

	if err != nil {
		return newFlags, DecodeFlagsError(err)
	}

	return newFlags, nil
}

// DecodeFlagsError is the error of a flag file that could not be decoded: the one [ConvertToFlagStruct] returns.
// A reader that decodes the file by another path reports its failure the same way.
func DecodeFlagsError(err error) error {
	return fmt.Errorf("decoding the flags: %w", err)
}

// UpdateCache replaces the cached flags with the flags of the new configuration.
func (c *ManagerImpl) UpdateCache(
	newFlags map[string]dto.DTO,
	log *slog.Logger,
	notifyChanges bool,
) error {
	newCache := NewInMemoryCache(c.service, c.logger)
	newCache.Init(newFlags)
	newCacheFlags := newCache.All()
	oldCacheFlags := map[string]flagdef.Flag{}

	c.mutex.Lock()
	old := c.inMemoryCache.Swap(newCache)
	c.latestUpdate = clock.Now()
	c.mutex.Unlock()
	// collect flags for compare (the old cache is immutable, no lock needed).
	if old != nil {
		oldCacheFlags = old.All()
	}

	if notifyChanges {
		// notify the changes
		c.notificationService.Notify(oldCacheFlags, newCacheFlags, log)
	}
	// persist the cache on disk
	if c.persistentFlagConfigurationFile != "" {
		c.PersistCache(oldCacheFlags, newCacheFlags)
	}

	return nil
}

// Close releases the resources of the cache manager.
func (c *ManagerImpl) Close() {
	// Wait for the in-flight persistence goroutines: nothing must write the persistent flag
	// configuration file after Close() returned. This cannot deadlock nor race with a new
	// PersistCache because the retriever manager stops the polling before calling Close(),
	// so no new persistence can be started at this point.
	c.persistWg.Wait()

	// Clear the cache
	c.inMemoryCache.Store(nil)

	if c.notificationService != nil {
		c.notificationService.Close()
	}
}

// GetFlag returns the cached flag with the given key, or an error if the flag does not exist.
func (c *ManagerImpl) GetFlag(key string) (*flagdef.InternalFlag, error) {
	current := c.inMemoryCache.Load()
	if current == nil {
		return nil, errImpossibleToReadThe
	}

	return current.getFlag(key)
}

// AllFlags returns a copy of all the cached flags.
func (c *ManagerImpl) AllFlags() (map[string]flagdef.Flag, error) {
	current := c.inMemoryCache.Load()
	if current == nil {
		return nil, errImpossibleToReadThe
	}

	return current.All(), nil
}

// AllFlagsReadOnly returns all the cached flags without copying them, and callers must not modify them.
func (c *ManagerImpl) AllFlagsReadOnly() (map[string]flagdef.Flag, error) {
	current := c.inMemoryCache.Load()
	if current == nil {
		return nil, errImpossibleToReadThe
	}

	return current.shared(), nil
}

// GetLatestUpdateDate returns the time of the last cache update.
func (c *ManagerImpl) GetLatestUpdateDate() time.Time {
	c.mutex.RLock()
	defer c.mutex.RUnlock()

	return c.latestUpdate
}

// PersistCache is writing the flags to a file to be able to restart without being able to access the retrievers.
// It is useful to have a fallback in case of a problem with the retrievers, such as a network issue.
//
// The persistence is done in a goroutine to not block the main thread.
func (c *ManagerImpl) PersistCache(oldCache, newCache map[string]flagdef.Flag) {
	c.persistWg.Go(func() {
		_, statErr := os.Stat(c.persistentFlagConfigurationFile)
		if !os.IsNotExist(statErr) && cmp.Equal(oldCache, newCache) {
			c.logger.Debug("No change in the cache, skipping the persist")

			return
		}

		data, err := yaml.Marshal(newCache)
		if err != nil {
			c.logger.Error("Error while marshalling flags to persist", slog.Any("error", err.Error()))

			return
		}

		err = os.WriteFile(c.persistentFlagConfigurationFile, data, 0o600)
		if err != nil {
			c.logger.Error("Error while writing flags to file", slog.Any("error", err.Error()))

			return
		}

		c.logger.Info(
			"Flags cache persisted to file",
			slog.String("file", c.persistentFlagConfigurationFile),
		)
	})
}
