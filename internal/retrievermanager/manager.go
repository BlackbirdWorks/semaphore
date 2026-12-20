package retrievermanager

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/internal/cache"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/shared"
)

const (
	errorLiteral = "error"
)

var errPersistentFile = errors.New("impossible to use the persistent flag configuration file")

var (
	errErrorWhileInitializingThe = errors.New("error while initializing the retrievers")
	errErrorWhileShuttingDown    = errors.New("error while shutting down the retrievers")
	errNoPersistentFlagAvailable = errors.New("no persistent flag available")
	errCacheIsNotInitialized     = errors.New("cache is not initialized")
)

// ManagerConfig is the configuration of the retriever manager.
type ManagerConfig struct {
	Name *string
	// Ticker is the source of the polls; nil is a real [time.Ticker]. An embedder that drives the manager from its own
	// clock sets it, and so does a test that polls by hand.
	Ticker                          Ticker
	FileFormat                      string
	PersistentFlagConfigurationFile string
	PollingInterval                 time.Duration
	DisableNotifierOnInit           bool
	StartWithRetrieverError         bool
	EnablePollingJitter             bool
}

// Manager is a struct that managed the retrievers.
type Manager struct {
	bgUpdater        *backgroundUpdater
	cacheManager     *cache.Manager
	logger           *slog.Logger
	retrievers       []retriever.Retriever
	managed          []retriever.Managed
	onErrorRetriever []retriever.Retriever
	config           ManagerConfig
	// errorMu guards onErrorRetriever: a poll and a forced refresh can run at the same time.
	errorMu sync.Mutex
	// initMu serializes the initialization of the retrievers: a poll and a forced refresh both retry the failed
	// ones, and a retriever must not be initialized twice at the same time.
	initMu sync.Mutex
	// pollingWg is done when the polling goroutine started by Init has returned.
	pollingWg sync.WaitGroup
	// stopPollingOnce guarantees that we close the background updater only once,
	// StopPolling is called by Shutdown() and may be called directly by a caller of the manager.
	stopPollingOnce sync.Once
	// paused is true while the client is offline: a tick of the poll then reads no retriever. The ticker keeps
	// running, so the polling goes on at the next tick once the manager is resumed.
	paused atomic.Bool
}

// NewManager create a new Manager.
func NewManager(
	config ManagerConfig, retrievers []retriever.Retriever, cacheManager *cache.Manager, logger *slog.Logger) *Manager {
	return &Manager{
		retrievers:       retrievers,
		managed:          adaptAll(retrievers),
		onErrorRetriever: make([]retriever.Retriever, 0),
		// the child belongs to this process: its lines and the calls of its retrievers carry the type
		logger:       logctx.Component(nilguard.LoggerOrDiscard(logger), "retriever"),
		cacheManager: cacheManager,
		config:       config,
	}
}

// adaptAll looks up what each retriever can do, once.
func adaptAll(retrievers []retriever.Retriever) []retriever.Managed {
	managed := make([]retriever.Managed, len(retrievers))
	for i, r := range retrievers {
		managed[i] = retriever.Adapt(r)
	}

	return managed
}

// Init the retrievers.
// This function will call the Init function of the retrievers that implements the InitializableRetriever interface.
func (m *Manager) Init(ctx context.Context) error {
	ctx = logctx.With(ctx, m.logger)

	m.initMu.Lock()
	initErr := m.initRetrievers(ctx, m.managed)
	m.initMu.Unlock()

	if initErr != nil {
		if !m.config.StartWithRetrieverError && m.config.PersistentFlagConfigurationFile == "" {
			return initErr
		}

		// the client starts without the retrievers that failed: the healthy ones, or the persistent file, serve the
		// flags and the polling retries the failed ones
		m.logger.ErrorContext(ctx, "A retriever failed to initialize, starting without it and retrying it at "+
			"each poll", slog.Any(errorLiteral, initErr))
	}

	err := m.retrieveFlags(ctx, true)
	if err == nil && initErr != nil && !m.hasFlags(ctx) {
		// a retriever that is not ready is skipped, so the read succeeded with no flag: that is the failure to
		// start with, and the fallback (the persistent file) serves what the healthy retrievers did not
		err = initErr
	}

	if err != nil {
		handleFirstRetrieverErrorErr := m.handleFirstRetrieverError(ctx, err)
		if handleFirstRetrieverErrorErr != nil {
			return handleFirstRetrieverErrorErr
		}
	}

	if m.config.PollingInterval > 0 {
		m.bgUpdater = newBackgroundUpdater(m.config.PollingInterval, m.config.EnablePollingJitter, m.config.Ticker)
		m.pollingWg.Go(func() { m.StartPolling(ctx) })
	}

	return nil
}

// StartPolling is the daemon that refreshes the cache every X seconds.
func (m *Manager) StartPolling(ctx context.Context) {
	if m.bgUpdater == nil || m.bgUpdater.ticks == nil {
		// polling is disabled (PollingInterval <= 0), there is nothing to poll.
		return
	}

	// the caller may give a context with no logger: the retrievers get the child of this manager (Init calls this
	// method with its own context)
	ctx = logctx.With(ctx, m.logger)

	// the loop ends with the updater (StopPolling), not with ctx; the retrievals run on the context of the loop, so
	// that StopPolling ends one that is slow and a startup context that ends does not end the polls after it
	loopCtx, release := m.bgUpdater.loopContext(ctx)
	defer release()

	cfg := poller.Config{
		Ticks:       m.bgUpdater.ticks,
		Wake:        nil,
		Wait:        nil,
		Rand:        nil,
		Backoff:     poller.Backoff{},
		Interval:    0,
		Spread:      0,
		MinWait:     0,
		StartSpread: 0,
		Immediate:   false,
	}

	err := poller.Run(loopCtx, &cfg, func(passCtx context.Context) error {
		if m.paused.Load() {
			return nil
		}

		err := m.retrieveFlagsAndUpdateCache(passCtx, false)
		if err != nil {
			m.logger.ErrorContext(
				passCtx,
				"Error while updating the cache.",
				slog.Any(errorLiteral, err),
			)
		}

		return err
	})
	if err != nil && (loopCtx.Err() == nil || poller.Refused(err)) {
		m.logger.ErrorContext(ctx, "The polling loop did not run.", slog.Any(errorLiteral, err))
	}
}

// SetPaused pauses (true) or resumes (false) the background polling: while it is paused a tick reads no retriever and
// changes no cache. A resumed manager polls again at the next tick. A poll that is already running finishes.
// ForceRefresh is not affected: its caller decides.
func (m *Manager) SetPaused(paused bool) {
	m.paused.Store(paused)
}

// StopPolling stops the background updater and waits for the polling goroutine to return.
// It is safe to call it several times: the underlying channel is closed only once, since
// StopPolling is called by Shutdown() and may also be called directly.
func (m *Manager) StopPolling() {
	m.stopPollingOnce.Do(func() {
		m.bgUpdater.close()
		// Wait for the polling goroutine to return, so that no retrieve, no cache update and
		// no write of the persistent flag configuration file can happen afterwards.
		m.pollingWg.Wait()
	})
}

// Shutdown the retrievers.
// This function will call the Shutdown function of the retrievers that implements the InitializableRetriever interface.
func (m *Manager) Shutdown(ctx context.Context) error {
	ctx = logctx.With(ctx, m.logger)

	// Stop the background updater before shutting the retrievers down, otherwise the polling
	// goroutine could use a retriever that is already shut down, and could keep writing the
	// persistent flag configuration file after Close() returned.
	m.StopPolling()

	// the cache is closed whether or not a retriever shuts down: its notifications and its persistence end with it
	defer func() {
		closeErr := m.cacheManager.Close(ctx)
		if closeErr != nil {
			logctx.From(ctx).WarnContext(ctx, "closing the cache did not finish", slog.Any("error", closeErr))
		}
	}()

	// the retrievers that fail are named by their type: a retriever value can hold credentials, which a "%v" of it
	// would print
	onErrorRetriever := make([]string, 0)

	for _, managed := range m.managed {
		err := managed.Shutdown(ctx)
		if err != nil {
			onErrorRetriever = append(onErrorRetriever, fmt.Sprintf("%T", managed.Source))
		}
	}

	if len(onErrorRetriever) > 0 {
		return fmt.Errorf("%w: %v", errErrorWhileShuttingDown, onErrorRetriever)
	}

	return nil
}

// GetCacheRefreshDate gives the last refresh date of the cache.
func (m *Manager) GetCacheRefreshDate() time.Time {
	return m.cacheManager.GetLatestUpdateDate()
}

// GetFlag returns the flag from the cache with the current state when calling this method.
func (m *Manager) GetFlag(flagKey string) (*flagdef.InternalFlag, error) {
	res, err := m.cacheManager.GetFlag(flagKey)
	if err != nil {
		return res, fmt.Errorf("getting the flag from the cache: %w", err)
	}

	return res, nil
}

// GetFlagsFromCache returns all the flags present in the cache with their
// current state when calling this method. If cache hasn't been initialized, an
// error reporting this is returned.
func (m *Manager) GetFlagsFromCache(_ context.Context) (map[string]flagdef.Flag, error) {
	if m == nil || m.cacheManager == nil {
		return nil, errCacheIsNotInitialized
	}

	res, err := m.cacheManager.AllFlags()
	if err != nil {
		return res, fmt.Errorf("getting all the flags from the cache: %w", err)
	}

	return res, nil
}

// GetFlagsFromCacheReadOnly is GetFlagsFromCache without the copy of the flags: it is for the
// callers inside the module that only read them (evaluation of all the flags).
func (m *Manager) GetFlagsFromCacheReadOnly(_ context.Context) (map[string]flagdef.Flag, error) {
	if m == nil || m.cacheManager == nil {
		return nil, errCacheIsNotInitialized
	}

	res, err := m.cacheManager.AllFlagsReadOnly()
	if err != nil {
		return res, fmt.Errorf("getting all the flags from the cache: %w", err)
	}

	return res, nil
}

// EachFlagFromCache is the flags of the cache as a view, without a copy: it is for the callers
// inside the module that only read them (evaluation of all the flags).
func (m *Manager) EachFlagFromCache() (cache.FlagView, error) {
	if m == nil || m.cacheManager == nil {
		return cache.FlagView{}, errCacheIsNotInitialized
	}

	flags, err := m.cacheManager.EachFlag()
	if err != nil {
		return cache.FlagView{}, fmt.Errorf("getting all the flags from the cache: %w", err)
	}

	return flags, nil
}

// ForceRefresh refreshes the flag configurations now and reports whether the refresh succeeded.
func (m *Manager) ForceRefresh(ctx context.Context) bool {
	ctx = logctx.With(ctx, m.logger)

	err := m.retrieveFlagsAndUpdateCache(ctx, false)
	if err != nil {
		m.logger.ErrorContext(
			ctx,
			"Error while force updating the cache.",
			slog.Any(errorLiteral, err),
		)

		return false
	}

	return true
}

// initRetrievers is a helper function to initialize the retrievers.
// A retriever that fails to initialize is appended to the onErrorRetriever slice.
func (m *Manager) initRetrievers(ctx context.Context, retrieversToInit []retriever.Managed) error {
	failed := make([]retriever.Retriever, 0)

	var initErrs []error

	for _, managed := range retrieversToInit {
		err := managed.Init(ctx, m.config.Name)
		if err != nil {
			failed = append(failed, managed.Source)
			initErrs = append(initErrs, fmt.Errorf("retriever %T: %w", managed.Source, err))
		}
	}

	m.errorMu.Lock()
	m.onErrorRetriever = failed
	m.errorMu.Unlock()

	if len(initErrs) > 0 {
		return fmt.Errorf("%w: %w", errErrorWhileInitializingThe, errors.Join(initErrs...))
	}

	return nil
}

// failedRetrievers returns the retrievers that failed to initialize.
func (m *Manager) failedRetrievers() []retriever.Retriever {
	m.errorMu.Lock()
	defer m.errorMu.Unlock()

	return slices.Clone(m.onErrorRetriever)
}

// retrieveFlagsAndUpdateCache is a function that will retrieve the flags from the retrievers and update the cache.
func (m *Manager) retrieveFlagsAndUpdateCache(ctx context.Context, isInit bool) error {
	m.retryFailedInit(ctx)

	return m.retrieveFlags(ctx, isInit)
}

// hasFlags says that the cache holds a flag.
func (m *Manager) hasFlags(ctx context.Context) bool {
	flags, err := m.GetFlagsFromCacheReadOnly(ctx)

	return err == nil && len(flags) > 0
}

// retryFailedInit initializes again the retrievers that failed to initialize. The retries are serialized, and the list
// is read under the lock: a retry that waited finds what the one before it left.
func (m *Manager) retryFailedInit(ctx context.Context) {
	m.initMu.Lock()
	defer m.initMu.Unlock()

	if failed := m.failedRetrievers(); len(failed) > 0 {
		_ = m.initRetrievers(ctx, adaptAll(failed))
	}
}

// retrieveFlags reads the flags of the retrievers and updates the cache.
func (m *Manager) retrieveFlags(ctx context.Context, isInit bool) error {
	newFlags, err := retrieve(ctx, m.managed, m.config.FileFormat, isInit)
	if err != nil {
		return err
	}

	m.updateCacheWithRetriever(ctx, newFlags, isInit)

	return nil
}

// updateCacheWithRetriever is a function that will update the cache with the new flags received from the retriever.
func (m *Manager) updateCacheWithRetriever(ctx context.Context, newFlags map[string]dto.DTO, isInit bool) {
	m.cacheManager.UpdateCache(
		logctx.With(ctx, m.logger),
		newFlags,
		!isInit || !m.config.DisableNotifierOnInit,
	)
}

// handleFirstRetrieverError is a function that will handle the first error when trying to retrieve
// the flags the first time when starting Semaphore.
func (m *Manager) handleFirstRetrieverError(ctx context.Context, err error) error {
	switch {
	case m.config.PersistentFlagConfigurationFile != "":
		errPersist := m.retrievePersistentLocalDisk(ctx)
		if errPersist != nil && !m.config.StartWithRetrieverError {
			// The two errors are written as text, not wrapped: a wrapped retriever error would let errors.As callers
			// (the CLI) match it.
			return fmt.Errorf("%w: %s [original error: %s]", errPersistentFile, errPersist.Error(), err.Error())
		}
	case !m.config.StartWithRetrieverError:
		return fmt.Errorf(
			"impossible to retrieve the flags, please check your configuration: %w",
			err,
		)
	default:
		// We accept to start with a retriever error, we will serve only default value
		m.logger.ErrorContext(ctx, "Impossible to retrieve the flags, starting with the "+
			"retriever error", slog.Any(errorLiteral, err))
	}

	return nil
}

// retrievePersistentLocalDisk is a function used in case we are not able to retrieve any flag when starting
// Semaphore.
// This function will look at any pre-existent persistent configuration and start with it.
func (m *Manager) retrievePersistentLocalDisk(ctx context.Context) error {
	if m.config.PersistentFlagConfigurationFile != "" {
		m.logger.ErrorContext(
			ctx,
			"Impossible to retrieve your flag configuration, trying to use the persistent"+
				" flag configuration file.",
			slog.String("path", m.config.PersistentFlagConfigurationFile),
		)

		_, err := os.Stat(m.config.PersistentFlagConfigurationFile)
		if err == nil {
			// we found the configuration file on the disk
			r := persistentFile{path: m.config.PersistentFlagConfigurationFile}

			newFlags, retrieveErr := retrieve(ctx, []retriever.Managed{retriever.Adapt(r)}, persistentFileFormat, true)
			if retrieveErr != nil {
				return retrieveErr
			}

			m.updateCacheWithRetriever(ctx, newFlags, true)

			return nil
		}

		m.logger.WarnContext(ctx, "No persistent flag configuration found",
			slog.String("path", m.config.PersistentFlagConfigurationFile))
	}

	return errNoPersistentFlagAvailable
}

// persistentFileFormat is the format of the persistent flag configuration file: the cache manager always writes
// YAML, whatever the format of the retrievers.
const persistentFileFormat = protocol.FormatYAML

// persistentFile is the retriever of the persistent flag configuration file: it reads the file the way the file
// retriever does.
type persistentFile struct{ path string }

// Retrieve implements [retriever.Retriever].
func (p persistentFile) Retrieve(context.Context) ([]byte, error) {
	content, err := shared.ReadFile(nil, p.path)
	if err != nil {
		return nil, fmt.Errorf("read persisted file: %w", err)
	}

	return content, nil
}

// retrieve is a function that will retrieve the flags from all the retrievers in parallel.
// On a refresh (isInit false) an empty read is refused with ErrEmptyContent; on the first load it keeps
// meaning "no flags".
// When one retriever fails, the context of the others is cancelled and retrieve returns once all of them have returned:
// no retriever of a failed call keeps running after it.
func retrieve(
	ctx context.Context, retrievers []retriever.Managed, fileFormat string, isInit bool,
) (map[string]dto.DTO, error) {
	if len(retrievers) == 1 {
		// one retriever: no goroutine, no channel and no copy of its flags
		result := retrieveOne(ctx, retrievers[0], 0, fileFormat, isInit)
		if result.Error != nil {
			return nil, result.Error
		}

		if result.Value == nil {
			return map[string]dto.DTO{}, nil
		}

		return result.Value, nil
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// resultsChan is the channel that will receive all the results.
	// It has room for one result per retriever, so that a retriever never waits to send its result.
	resultsChan := make(chan retrieveResult, len(retrievers))

	var wg sync.WaitGroup

	for index, r := range retrievers {
		// Launching GO routines to retrieve all files in parallel.
		wg.Go(func() { resultsChan <- retrieveOne(ctx, r, index, fileFormat, isInit) })
	}

	retrieversResults := make([]map[string]dto.DTO, len(retrievers))

	var firstErr error

	for range retrievers {
		res := <-resultsChan
		if res.Error != nil {
			if firstErr == nil {
				firstErr = res.Error
				// the others have no use for what they are reading: stop them, then wait for them
				cancel()
			}

			continue
		}

		retrieversResults[res.Index] = res.Value
	}

	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}

	// merge all the flags
	newFlags := map[string]dto.DTO{}
	for _, flags := range retrieversResults {
		maps.Copy(newFlags, flags)
	}

	return newFlags, nil
}

// retrieveOne reads one retriever and converts what it returned. A panic of the retriever is the error of its result:
// the call returns it, the application goes on.
func retrieveOne(
	ctx context.Context, r retriever.Managed, index int, fileFormat string, isInit bool,
) retrieveResult {
	var result retrieveResult

	func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				panicguard.Report(ctx, "retrieve the flags", recovered)

				result = retrieveResult{
					Error: fmt.Errorf("retrieve the flags: %w", panicguard.ErrPanic), Index: index,
				}
			}
		}()

		result = readOne(ctx, r, index, fileFormat, isInit)
	}()

	return result
}

// readOne reads one retriever and converts what it returned.
func readOne(
	ctx context.Context, r retriever.Managed, index int, fileFormat string, isInit bool,
) retrieveResult {
	// If the retriever is not ready, we ignore it
	if !r.Ready() {
		return retrieveResult{Error: nil, Value: map[string]dto.DTO{}, Index: index}
	}

	rawValue, err := r.Source.Retrieve(ctx)
	if err != nil {
		return retrieveResult{Error: err, Value: nil, Index: index}
	}

	if !isInit && len(bytes.TrimSpace(rawValue)) == 0 {
		return retrieveResult{Error: retriever.ErrEmptyContent, Value: nil, Index: index}
	}

	convertedFlag, err := dto.ConvertToFlagStruct(rawValue, r.OutputFormat(fileFormat))
	if err == nil && !isInit && convertedFlag == nil {
		// No document at all (comments, `---`, `null`): not the explicit `{}`.
		err = retriever.ErrEmptyContent
	}

	return retrieveResult{Error: err, Value: convertedFlag, Index: index}
}

// retrieveResult is the result of one retriever of a call to all of them.
type retrieveResult struct {
	Error error
	Value map[string]dto.DTO
	Index int
}
