package cache

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.opentelemetry.io/otel/trace"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/notification"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

// persistedFileMode is the mode of a new persistent file.
const persistedFileMode os.FileMode = 0o600

var (
	errImpossibleToReadThe = errors.New("impossible to read the flag before the initialisation")
)

// Manager caches the flag configurations in memory and gives access to the flags.
//
//nolint:govet // fieldalignment: the original order is 3-5% faster on GetFlag (cache-line layout, measured)
type Manager struct {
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
	// persistMutex serializes the writes of the persistent file; attemptedSeq is the sequence of the newest snapshot
	// whose write was started, so that an older snapshot never replaces a newer one, whether the newer write succeeded
	// or failed.
	persistMutex sync.Mutex
	attemptedSeq uint64
	// persisted is the snapshot the last successful write put in the file, kept under persistMutex: an unchanged
	// reload is skipped only when it equals what the file holds, so a failed write is retried by the next reload.
	persisted map[string]flagdef.Flag
	// writeFile writes the persistent file.
	writeFile FileWriter
	// seq numbers the snapshots of the cache in the order they replaced each other; it is read and written under mutex.
	seq uint64
	// service validates the flags that are loaded, and owns the parses of their queries.
	service *flagdef.Service
}

// Option customizes the Manager that New creates.
type Option func(*Manager)

// FileWriter replaces the content of the file at path with data; perm is the mode of a file that does not exist yet.
type FileWriter func(path string, data []byte, perm os.FileMode) error

// FlagView is the cached flags as they were when it was taken, for a caller that only reads them. It is a small value
// type, so that walking it with [FlagView.All] makes no closure on the heap.
type FlagView struct {
	flags map[string]*flagdef.InternalFlag
}

// WithService makes the manager validate its flags with svc, which the caller owns (and closes).
// By default the manager creates a Service of its own.
func WithService(svc *flagdef.Service) Option {
	return func(m *Manager) { m.service = svc }
}

// WithFileWriter makes the manager write its persistent file with write instead of an atomic replace on disk.
func WithFileWriter(write FileWriter) Option {
	return func(m *Manager) { m.writeFile = write }
}

// New returns a cache manager configured with the given options.
func New(
	notificationService notification.Service,
	persistentFlagConfigurationFile string,
	logger *slog.Logger,
	opts ...Option,
) *Manager {
	logger = nilguard.LoggerOrDiscard(logger)

	mgr := &Manager{
		logger:                          logger,
		mutex:                           sync.RWMutex{},
		notificationService:             notificationService,
		persistentFlagConfigurationFile: persistentFlagConfigurationFile,
	}
	for _, opt := range opts {
		opt(mgr)
	}

	if mgr.writeFile == nil {
		mgr.writeFile = writeFileAtomic
	}

	if mgr.service == nil {
		mgr.service = flagdef.NewService()
	}

	mgr.inMemoryCache.Store(NewInMemoryCache(mgr.service))

	return mgr
}

// UpdateCache replaces the cached flags with the flags of the new configuration.
func (c *Manager) UpdateCache(
	ctx context.Context,
	newFlags map[string]dto.DTO,
	notifyChanges bool,
) {
	// the logger of the caller's context is kept; the manager's own logger serves a context that carries none
	ctx = c.withLogger(ctx)

	newCache := NewInMemoryCache(c.service)
	newCache.Init(ctx, newFlags)

	c.mutex.Lock()
	old := c.inMemoryCache.Swap(newCache)
	c.latestUpdate = clock.Now()
	c.seq++
	seq := c.seq
	c.mutex.Unlock()

	// the notification and the file are the only readers of the reload: a reload that does neither compares and copies
	// nothing
	notify := notifyChanges && c.notificationService != nil
	if !notify && c.persistentFlagConfigurationFile == "" {
		return
	}

	if notify {
		// the old cache is immutable, so the flags are compared where they are; only the flags that differ are copied,
		// because a notifier keeps them. The service tells the same diff from the two maps: a flag in both with the
		// same definition is in neither
		oldFlags, newFlags := changedFlags(old, newCache)

		c.notificationService.Notify(ctx, oldFlags, newFlags)
	}
	// persist the cache on disk: the flags of the new cache are immutable and the file only reads them
	if c.persistentFlagConfigurationFile != "" {
		c.persistAsync(ctx, seq, newCache.shared())
	}
}

// sameFlags compares two flag maps using InternalFlag.SameDefinition when both entries are *flagdef.InternalFlag,
// falling back to cmp.Equal for any other implementation.
func sameFlags(left, right map[string]flagdef.Flag) bool {
	if len(left) != len(right) {
		return false
	}

	for key, before := range left {
		after, ok := right[key]
		if !ok {
			return false
		}

		leftInternal, okLeft := before.(*flagdef.InternalFlag)
		rightInternal, okRight := after.(*flagdef.InternalFlag)

		if okLeft && okRight {
			if !leftInternal.SameDefinition(rightInternal) {
				return false
			}

			continue
		}

		if !cmp.Equal(before, after) {
			return false
		}
	}

	return true
}

// changedFlags returns, as deep copies, the flags that the reload deleted, added or changed: the old and the new flags
// that differ in their definition, the old flags that went away and the new flags that came. A flag of both caches with
// the same definition is in neither map. The old cache can be nil.
func changedFlags(old, current *InMemoryCache) (map[string]flagdef.Flag, map[string]flagdef.Flag) {
	oldFlags := map[string]flagdef.Flag{}
	newFlags := map[string]flagdef.Flag{}

	if old != nil {
		for key, before := range old.Flags {
			after, kept := current.Flags[key]
			if kept && before.SameDefinition(after) {
				continue
			}

			oldFlags[key] = before.DeepCopy()

			if kept {
				newFlags[key] = after.DeepCopy()
			}
		}
	}

	for key, after := range current.Flags {
		if old == nil {
			newFlags[key] = after.DeepCopy()

			continue
		}

		if _, existed := old.Flags[key]; !existed {
			newFlags[key] = after.DeepCopy()
		}
	}

	return oldFlags, newFlags
}

// Close releases the resources of the cache manager. ctx bounds the wait for the notifications in flight: when it ends
// first the error wraps its cause.
func (c *Manager) Close(ctx context.Context) error {
	// Wait for the in-flight persistence goroutines: nothing must write the persistent flag
	// configuration file after Close() returned. This cannot deadlock nor race with a new
	// PersistCache because the retriever manager stops the polling before calling Close(),
	// so no new persistence can be started at this point.
	c.persistWg.Wait()

	// Clear the cache
	c.inMemoryCache.Store(nil)

	if c.notificationService == nil {
		return nil
	}

	err := c.notificationService.Close(ctx)
	if err != nil {
		return fmt.Errorf("closing the notification service: %w", err)
	}

	return nil
}

// GetFlag returns the cached flag with the given key, or an error if the flag does not exist.
func (c *Manager) GetFlag(key string) (*flagdef.InternalFlag, error) {
	current := c.inMemoryCache.Load()
	if current == nil {
		return nil, errImpossibleToReadThe
	}

	return current.getFlag(key)
}

// AllFlags returns a copy of all the cached flags.
func (c *Manager) AllFlags() (map[string]flagdef.Flag, error) {
	current := c.inMemoryCache.Load()
	if current == nil {
		return nil, errImpossibleToReadThe
	}

	return current.All(), nil
}

// AllFlagsReadOnly returns all the cached flags without copying them, and callers must not modify them.
func (c *Manager) AllFlagsReadOnly() (map[string]flagdef.Flag, error) {
	current := c.inMemoryCache.Load()
	if current == nil {
		return nil, errImpossibleToReadThe
	}

	return current.shared(), nil
}

// Len is the number of flags of the view.
func (v FlagView) Len() int { return len(v.flags) }

// All is the flags of the view as a sequence.
func (v FlagView) All() iter.Seq2[string, *flagdef.InternalFlag] { return maps.All(v.flags) }

// EachFlag returns the cached flags as a view, without copying them into a map: the view walks the flags of the cache
// as they are now. The map is not given out, so a caller cannot change it; the flags are the ones GetFlag returns,
// shared by every reader, and the caller must only read them.
func (c *Manager) EachFlag() (FlagView, error) {
	current := c.inMemoryCache.Load()
	if current == nil {
		return FlagView{}, errImpossibleToReadThe
	}

	return FlagView{flags: current.Flags}, nil
}

// GetLatestUpdateDate returns the time of the last cache update.
func (c *Manager) GetLatestUpdateDate() time.Time {
	c.mutex.RLock()
	defer c.mutex.RUnlock()

	return c.latestUpdate
}

// PersistCache is writing the flags to a file to be able to restart without being able to access the retrievers.
// It is useful to have a fallback in case of a problem with the retrievers, such as a network issue.
//
// The persistence is done in a goroutine to not block the main thread.
func (c *Manager) PersistCache(ctx context.Context, _, newCache map[string]flagdef.Flag) {
	c.mutex.Lock()
	c.seq++
	seq := c.seq
	c.mutex.Unlock()

	c.persistAsync(ctx, seq, newCache)
}

// withLogger returns ctx when it carries a logger, else ctx with the logger of the manager.
func (c *Manager) withLogger(ctx context.Context) context.Context {
	if _, ok := logctx.Lookup(ctx); ok {
		return ctx
	}

	return logctx.With(ctx, c.logger)
}

// persistAsync writes the snapshot numbered seq in a goroutine.
func (c *Manager) persistAsync(ctx context.Context, seq uint64, newCache map[string]flagdef.Flag) {
	c.persistWg.Go(func() {
		// a panic of the marshalling or of the write ends this persist with a record: the cache in memory serves, the
		// file keeps its last content, and the next change persists again
		// the persist is background work: it keeps the logger and the values of the caller, not its span, so that no
		// record of it carries the trace of the poll that caused it
		detached := trace.ContextWithSpanContext(context.WithoutCancel(ctx), trace.SpanContext{})
		guarded := c.withLogger(detached)
		panicguard.Run(guarded, "persist the flag cache", func() { c.persist(guarded, seq, newCache) })
	})
}

// persist writes the flags to the file of the manager when they changed.
func (c *Manager) persist(ctx context.Context, seq uint64, newCache map[string]flagdef.Flag) {
	logger := logctx.From(ctx)

	c.persistMutex.Lock()
	defer c.persistMutex.Unlock()

	// a snapshot is written only when no newer one was attempted: the file never goes back to an older state, and a
	// failed write of the newest snapshot leaves the previous file, which the next reload replaces
	if seq < c.attemptedSeq {
		logger.LogAttrs(ctx, slog.LevelDebug, "A newer cache was persisted already, skipping the persist")

		return
	}

	c.attemptedSeq = seq

	// before the first successful write the manager has put nothing in the file: an empty reload leaves it as it is
	written := c.persisted
	if written == nil {
		written = map[string]flagdef.Flag{}
	}

	_, statErr := os.Stat(c.persistentFlagConfigurationFile)
	if !errors.Is(statErr, os.ErrNotExist) && sameFlags(written, newCache) {
		logger.LogAttrs(ctx, slog.LevelDebug, "No change in the cache, skipping the persist")

		return
	}

	data, err := yaml.Marshal(newCache)
	if err != nil {
		logger.LogAttrs(ctx, slog.LevelError, "Error while marshalling flags to persist",
			slogkit.Err(err))

		return
	}

	err = c.writeFile(c.persistentFlagConfigurationFile, data, persistedFileMode)
	if err != nil {
		logger.LogAttrs(ctx, slog.LevelError, "Error while writing flags to file",
			slogkit.Err(err))

		return
	}

	c.persisted = newCache

	logger.LogAttrs(
		ctx,
		slog.LevelInfo,
		"Flags cache persisted to file",
		slog.String("file", c.persistentFlagConfigurationFile),
	)
}

// writeFileAtomic writes the data to a temporary file in the directory of the target and renames it over the target:
// a reader sees the old file or the new one, never a part of it, and a failed write leaves the old file. The target
// keeps the permissions it has; a new one gets perm.
func writeFileAtomic(path string, data []byte, perm os.FileMode) (err error) {
	info, statErr := os.Lstat(path)
	if statErr == nil && info.Mode().IsRegular() {
		perm = info.Mode().Perm()
	}

	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create the temporary file: %w", err)
	}

	defer func() {
		if err != nil {
			//nolint:errcheck // best-effort close during teardown or error rollback
			_ = tmp.Close()
			//nolint:errcheck // best-effort temp file/directory cleanup
			_ = os.Remove(tmp.Name())
		}
	}()

	_, err = tmp.Write(data)
	if err != nil {
		return fmt.Errorf("write the temporary file: %w", err)
	}

	err = tmp.Chmod(perm)
	if err != nil {
		return fmt.Errorf("set the mode of the temporary file: %w", err)
	}

	err = tmp.Close()
	if err != nil {
		return fmt.Errorf("close the temporary file: %w", err)
	}

	err = os.Rename(tmp.Name(), path)
	if err != nil {
		return fmt.Errorf("replace the file: %w", err)
	}

	return nil
}
