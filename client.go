package semaphore

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/cache"
	"github.com/blackbirdworks/semaphore/internal/notification"
	"github.com/blackbirdworks/semaphore/internal/retrievermanager"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
)

// Client is the main object of the library:
// it contains the cache, the config, the updater and the exporter.
type Client struct {
	trackingEventDataExporter exporter.Manager[*exporter.TrackingEvent]
	featureEventDataExporter  exporter.Manager[*exporter.FeatureEvent]
	retrieverManager          *retrievermanager.Manager
	// eventWorkerStop is closed by Close to ask the worker to drain the queue and exit.
	eventWorkerStop chan struct{}
	// evaluationService owns the caches of the flag evaluation (parsed queries, scheduled rollouts, ...).
	// It is created with the client, shared by the cache that validates the flags and by the
	// evaluations, and released by Close.
	evaluationService *flagdef.Service
	// eventQueue is the bounded queue between the evaluations and the goroutine that adds the
	// events in the exporter, so that an evaluation never blocks on (nor spawns a goroutine for)
	// the exporter. It is nil when there is no exporter for the evaluation events.
	eventQueue chan *exporter.FeatureEvent
	// enrichment is the evaluation context enrichment (with the env), built once by evaluationEnrichment.
	enrichment map[string]any
	// dropSignal asks reportDrops to write the warning about the dropped events.
	dropSignal chan struct{}
	config     Config
	// evalExporterWg waits for the event worker to finish before closing the client
	evalExporterWg sync.WaitGroup
	// droppedEvents counts the evaluation events dropped because eventQueue was full.
	droppedEvents atomic.Int64
	// setOfflineMu makes the two steps of SetOffline (the offline flag and the pause of the polling) one step: two
	// concurrent calls never leave the flag of one and the pause of the other. It is taken before nothing else;
	// SetPaused takes no lock.
	setOfflineMu sync.Mutex
	// offline is the offline mode of the client, read by every evaluation and set by SetOffline.
	offline        atomic.Bool
	eventAdmission sync.RWMutex
	closeOnce      sync.Once
	enrichmentOnce sync.Once
	// closing is set by Close, under eventAdmission, before the event workers are asked to stop: an
	// event is only put in eventQueue while it is false, so that nothing is queued after the final drain.
	closing bool
}

// DefaultEventQueueSize is the default value of Config.EventQueueSize.
const DefaultEventQueueSize = 65536

// New creates a new semaphore instances that retrieve the config from a YAML file
// and return everything you need to manage your flags.
func New(config *Config) (*Client, error) {
	return NewWithContext(context.Background(), config)
}

// NewWithContext creates a new semaphore instance using ctx to initialize the configured retrievers.
//
// The configuration is copied: defaults are set on the copy, the given Config is left as it is.
func NewWithContext(ctx context.Context, given *Config) (*Client, error) {
	ctx = nilguard.ContextOrBackground(ctx)

	if given == nil {
		return nil, errNilConfig
	}

	config := *given
	config.Initialize()

	client := &Client{
		config:         config,
		evalExporterWg: sync.WaitGroup{},
		//nolint:contextcheck // flagdef.NewService warns on legacy settings without an operation context
		evaluationService: flagdef.NewService(
			flagdef.WithLogger(config.serviceLogger()),
			flagdef.WithSegments(config.Segments),
		),
	}

	if config.Offline {
		// in case we are in offline mode, we don't need to initialize the cache since we will not use it.
		client.config.internalLogger.InfoContext(ctx, "Semaphore is in offline mode")

		return client, nil
	}

	retrieverManager, err := initializeRetrieverManager(ctx, &config, client.evaluationService)
	if err != nil && (retrieverManager == nil || !config.StartWithRetrieverError) {
		if retrieverManager != nil {
			// the retrievers that started are released: the client that was refused is not there to close them
			shutdownErr := retrieverManager.Shutdown(ctx)
			if shutdownErr != nil {
				client.config.internalLogger.LogAttrs(ctx, slog.LevelWarn,
					"The retrievers of the refused client did not stop cleanly", slog.Any("error", shutdownErr))
			}
		}

		return nil, err
	}

	client.retrieverManager = retrieverManager
	client.featureEventDataExporter, client.trackingEventDataExporter = initializeDataExporters(
		&config, client.config.internalLogger)
	client.startEventWorker(ctx)
	config.internalLogger.DebugContext(ctx, "Semaphore is initialized")

	return client, nil
}

// initializeNotificationService is a function that will initialize the notification service with the notifiers.
func initializeNotificationService(config *Config) *notification.Dispatcher {
	// a copy: appending to the slice of the caller would write into its spare capacity
	notifiers := append(slices.Clone(config.Notifiers), &notification.LogNotifier{})

	return notification.NewDispatcher(notifiers)
}

// errInitRetrieversFormat is the format of the error of the initialization of the retrievers.
const errInitRetrieversFormat = "impossible to initialize the retrievers, please check your configuration: %w"

// initializeRetrieverManager is a function that will initialize the retriever manager with the retrievers.
func initializeRetrieverManager(
	ctx context.Context, config *Config, evaluationService *flagdef.Service,
) (*retrievermanager.Manager, error) {
	retrievers, err := config.GetRetrievers()
	if err != nil {
		return nil, fmt.Errorf(errInitRetrieversFormat, err)
	}

	mngrConfig := retrievermanager.ManagerConfig{
		FileFormat:                      config.FileFormat,
		DisableNotifierOnInit:           config.DisableNotifierOnInit,
		PersistentFlagConfigurationFile: config.PersistentFlagConfigurationFile,
		StartWithRetrieverError:         config.StartWithRetrieverError,
		EnablePollingJitter:             config.EnablePollingJitter,
		PollingInterval:                 config.PollingInterval,
		Name:                            config.Name,
		Ticker:                          nil, // the real ticker of the polling interval
	}

	notificationService := initializeNotificationService(config)
	// init internal cache
	//nolint:contextcheck // cache.New initializes InMemoryCache/flagdef without an operation context
	cacheMngr := cache.New(
		notificationService,
		config.PersistentFlagConfigurationFile,
		config.internalLogger,
		cache.WithService(evaluationService),
	)

	manager := retrievermanager.NewManager(mngrConfig, retrievers, cacheMngr, config.internalLogger)

	err = manager.Init(ctx)
	if err != nil {
		return manager, fmt.Errorf(errInitRetrieversFormat, err)
	}

	return manager, nil
}

func initializeDataExporters(config *Config, logger *slog.Logger) (
	exporter.Manager[*exporter.FeatureEvent], exporter.Manager[*exporter.TrackingEvent],
) {
	exporters := config.GetDataExporters()
	featureEventExporterConfigs := make([]exporter.Config, 0)
	trackingEventExporterConfigs := make([]exporter.Config, 0)

	if len(exporters) > 0 {
		for _, exp := range exporters {
			expCfg := exporter.Config{
				Exporter:         exp.Exporter,
				FlushInterval:    exp.FlushInterval,
				MaxEventInMemory: exp.MaxEventInMemory,
				MaxQueuedEvents:  exp.MaxQueuedEvents,
				MaxBytes:         0, // the root client has no byte limit
				MaxFlushBackoff:  0, // the fixed pause of one second
				RetryMaxElapsed:  0, // the root client has no retry
				Now:              nil,
			}
			if exp.ExporterEventType == TrackingEventExporter {
				trackingEventExporterConfigs = append(trackingEventExporterConfigs, expCfg)

				continue
			}

			featureEventExporterConfigs = append(featureEventExporterConfigs, expCfg)
		}
	}

	var trackingEventManager exporter.Manager[*exporter.TrackingEvent]
	if len(trackingEventExporterConfigs) > 0 {
		trackingEventManager = exporter.NewManager[*exporter.TrackingEvent](
			trackingEventExporterConfigs, config.ExporterCleanQueueInterval, logger)
		trackingEventManager.Start()
	}

	var featureEventManager exporter.Manager[*exporter.FeatureEvent]
	if len(featureEventExporterConfigs) > 0 {
		featureEventManager = exporter.NewManager[*exporter.FeatureEvent](
			featureEventExporterConfigs, config.ExporterCleanQueueInterval, logger)
		featureEventManager.Start()
	}

	return featureEventManager, trackingEventManager
}

// Close wait until thread are done.
// The events of the evaluations that finish while Close runs are exported by its final flush; an
// evaluation that finishes after Close has returned has nowhere to send its event.
func (g *Client) Close() {
	g.CloseWithContext(context.Background())
}

// CloseWithContext waits until background workers are done, passing ctx to retriever shutdown.
// The events of the evaluations that finish while CloseWithContext runs are exported by its final flush;
// an evaluation that finishes after CloseWithContext has returned has nowhere to send its event.
func (g *Client) CloseWithContext(ctx context.Context) {
	if g == nil {
		return
	}

	ctx = nilguard.ContextOrBackground(ctx)

	if g.retrieverManager != nil {
		err := g.retrieverManager.Shutdown(ctx)
		if err != nil {
			g.config.internalLogger.LogAttrs(ctx, slog.LevelWarn,
				"The retrievers did not stop cleanly", slog.Any("error", err))
		}
	}
	// we have to wait for the event worker (it drains the queue) before stopping the exporter
	g.closeOnce.Do(func() {
		// wait for the evaluations that are putting their event in the queue, and refuse the next ones
		g.eventAdmission.Lock()
		g.closing = true
		g.eventAdmission.Unlock()

		if g.eventWorkerStop != nil {
			close(g.eventWorkerStop)
		}
	})
	g.evalExporterWg.Wait()

	if g.featureEventDataExporter != nil {
		g.stopExporter(ctx, g.featureEventDataExporter)
	}

	if g.trackingEventDataExporter != nil {
		g.stopExporter(ctx, g.trackingEventDataExporter)
	}

	g.evaluationService.Close()
}

// CacheRefreshDate gives the last refresh date of the cache.
func (g *Client) CacheRefreshDate() time.Time {
	if g.IsOffline() || g.retrieverManager == nil {
		return time.Time{}
	}

	return g.retrieverManager.GetCacheRefreshDate()
}

// EvaluationService returns the evaluation service of the client: the owner of the caches that
// evaluating (and validating) its flags uses. Pass it in flag.Context.Service when you evaluate the
// flags that FlagsFromCache returns. It is never nil.
func (g *Client) EvaluationService() *flagdef.Service {
	return g.evaluationService
}

// EvaluationContextEnrichment returns the evaluation context enrichment.
func (g *Client) EvaluationContextEnrichment() map[string]any {
	return g.config.EvaluationContextEnrichment
}

// ForceRefresh is a function that forces to call the retrievers and refresh the configuration of flags.
// This function can be called explicitly to refresh the flags if you know that a change has been made in
// the configuration.
func (g *Client) ForceRefresh() bool {
	return g.ForceRefreshWithContext(context.Background())
}

// ForceRefreshWithContext is a function that forces to call the retrievers and refresh the configuration of flags.
// This function can be called explicitly to refresh the flags if you know that a change has been made in
// the configuration.
func (g *Client) ForceRefreshWithContext(ctx context.Context) bool {
	if g.IsOffline() || g.retrieverManager == nil {
		return false
	}

	return g.retrieverManager.ForceRefresh(ctx)
}

// SetOffline updates the config Offline parameter. An offline client reads no retriever: the background polling
// skips its ticks while the client is offline, and goes on at the next tick once it is back online. A poll that is
// already running when the client goes offline finishes.
//
// A client created offline (Config.Offline true in New) has no retrievers and cannot get any: SetOffline does
// nothing for it, it stays offline and IsOffline stays true.
func (g *Client) SetOffline(control bool) {
	if g.retrieverManager == nil {
		return
	}

	// Both steps run under one lock: the last call to return decides the flag and the pause alike.
	g.setOfflineMu.Lock()
	defer g.setOfflineMu.Unlock()

	g.offline.Store(control)
	g.retrieverManager.SetPaused(control)
}

// IsOffline allows knowing if the feature flag is in offline mode. A client created offline is always offline.
func (g *Client) IsOffline() bool {
	return g.retrieverManager == nil || g.offline.Load()
}

// PollingInterval is the polling interval between two refreshes of the cache.
func (g *Client) PollingInterval() int64 {
	return g.config.PollingInterval.Milliseconds()
}

// stopExporter stops the manager of an exporter within ctx; what it could not flush is logged with its count.
func (g *Client) stopExporter(ctx context.Context, manager interface{ Stop(context.Context) error }) {
	err := manager.Stop(ctx)
	if err != nil {
		g.config.internalLogger.LogAttrs(ctx, slog.LevelError, "the exporter did not flush all its events",
			slog.Any("error", err))
	}
}
