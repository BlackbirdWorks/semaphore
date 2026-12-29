// Package relayapp wires and runs the relay proxy: the command line, the start, the reloads and the ordered stop.
// The main package of the binary only builds the signal context and calls [Main].
package relayapp

import (
	"context"
	"crypto/fips140"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"slices"
	"sync"
	"syscall"
	"time"

	"k8s.io/klog/v2"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relayapp/internal/cmdline"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relayapp/internal/redislog"
	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/pkgs/buildinfo"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

// logFormatText is the format of the file that the logger calls logfmt.
const logFormatText = "text"

// exitUsage is the exit code of a command line that does not parse.
const exitUsage = 2

// stopSteps is the number of steps of the shutdown that can fail.
const stopSteps = 5

const banner = `█▀ █▀▀ █▀▄▀█ ▄▀█ █▀█ █ █ █▀█ █▀█ █▀▀
▄█ ██▄ █ ▀ █ █▀█ █▀▀ █▀█ █▄█ █▀▄ ██▄

Semaphore Relay Proxy - Version %s
_____________________________________________`

// startFailureCloseBound bounds the close of the streams of a start that failed.
const startFailureCloseBound = time.Second

// msgUndelivered is the record of a shutdown that ended with events that were not confirmed delivered.
const msgUndelivered = "shutdown finished with undelivered events"

// stopTelemetryBound bounds the stop of OpenTelemetry: a collector that does not answer must not hold the exit of the
// relay for long. It is the stop's own bound, not part of the shutdown timeout.
const stopTelemetryBound = 3 * time.Second

// errLoopsNotStopped is wrapped by the error of a shutdown whose loops outlived its deadline.
var errLoopsNotStopped = errors.New("the loops of the relay did not stop")

// errStoppedByRequest is wrapped by the error of a shutdown whose context ended: a second stop request came.
var errStoppedByRequest = errors.New("a second stop request ended the shutdown")

// errMetricsSetup is wrapped by the error of the metrics that can not be set up.
var errMetricsSetup = errors.New("impossible to initialize the prometheus metrics")

// Build is what the linker stamps into the binary (-X main.version=...).
type Build = buildinfo.Linked

// Options are the settings of a run of the relay: what the process gives it, and the seams that a caller of [Main]
// replaces (a listener, a scheduler, the contexts of the shutdown).
type Options struct {
	// Stdout receives the version and the banner, Stderr the logs.
	Stdout io.Writer
	Stderr io.Writer
	// WithExporterWindow bounds the drain of the exporters, like [context.WithTimeout]: its timeout is the longest
	// drain deadline of the exporters, and its parent is not the stop context of the servers. A test replaces it
	// with a context that it ends itself.
	WithExporterWindow func(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc)
	// ShutdownContext returns the context of the shutdown, which must not be derived from the cancelled context of
	// the run. It ends when the relay is told to stop hard (the second signal). The context of a new signal
	// watcher when nil.
	ShutdownContext func(parent context.Context) (context.Context, context.CancelFunc)
	// DrainWait waits for the drain delay or for ctx; a test replaces it with a gate. The timer of the process
	// when nil.
	DrainWait func(ctx context.Context, delay time.Duration) error
	// WithTimeout bounds the stop that follows the drain delay, like [context.WithTimeout]; a test replaces it
	// with a context that it ends itself.
	WithTimeout func(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc)
	// OnDraining is called with the context of the shutdown once the readiness answers shutting-down and before the
	// drain delay starts.
	OnDraining func(ctx context.Context)
	// Reload asks for a reload of the bootstrap file (SIGHUP).
	Reload <-chan struct{}
	// RouteLibraryLogs receives the logger of the relay once, as soon as it is built, so that the process can route the
	// logs of a library that logs through a global (client-go logs through klog) into it. Nil routes nothing: the
	// process sets it with [WithKlog], a test leaves it alone, so that no test changes a global.
	RouteLibraryLogs func(*slog.Logger)
	// Build is the version, commit and date stamped by the linker.
	Build Build
	// Load reads the file and the environment.
	Load bootstrap.LoadOptions
	// Args are the command line arguments, without the program name.
	Args []string
	// ServerOptions are added to the options of the API server (a test gives it its listeners).
	ServerOptions []api.Option
	// Deps are the injected dependencies of the core (a test scheduler, a cache directory file system); the logger,
	// the metrics registry, the secrets and the broadcast of the streams are set by [run].
	Deps relaycore.Deps
}

// Option changes the [Options] of a run of [Main].
type Option func(*Options)

// relay is a started relay: the core, the streams and the HTTP server.
type relay struct {
	log       *slog.Logger
	drainWait func(ctx context.Context, delay time.Duration) error
	core      *relaycore.Core
	streams   *corehttp.Streams
	ready     *corehttp.Readiness
	server    *api.Server
	otel      *opentelemetry.OtelService
	runCancel context.CancelFunc
	// failedCtx ends when the core or a listener failed after the start; fail ends it.
	failedCtx   context.Context //nolint:containedctx // the failure of the relay, read by wait
	fail        context.CancelFunc
	onDraining  func(ctx context.Context)
	withTimeout func(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc)
	withWindow  func(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc)
	loops       ctxwait.Group
	timeout     time.Duration
	drainDelay  time.Duration
}

// WithKlog routes the logs of client-go, which go through klog, into the logger of the relay: the one place that sets
// the global of klog, called by the process only. The verbosity of klog follows the level of the logger (a debug level
// shows what client-go logs at verbosity 1 to 4; the default shows its warnings and errors).
func WithKlog() Option {
	return func(opts *Options) { opts.RouteLibraryLogs = klog.SetSlogLogger }
}

// WithRedisLog routes the internal log of go-redis (which has one logger for the whole process, and quotes server
// addresses) into the logger of the relay at debug level, with the arguments dropped. It runs after any hook that is
// already set, so it combines with [WithKlog]. Only the process uses it; the libraries and the tests change no logger.
func WithRedisLog() Option {
	return WithRedisLogSetter(redislog.Install)
}

// WithRedisLogSetter is [WithRedisLog] with the function that makes the logger the one of go-redis: a test passes its
// own, so that no test changes the global of go-redis.
func WithRedisLogSetter(set func(redislog.Logger)) Option {
	return func(opts *Options) {
		previous := opts.RouteLibraryLogs

		opts.RouteLibraryLogs = func(logger *slog.Logger) {
			if previous != nil {
				previous(logger)
			}

			set(redislog.New(logger))
		}
	}
}

// Main runs the relay on the environment that lookupEnv reads (the process reads it only in main.go) until ctx is
// cancelled (SIGTERM, SIGINT) and returns the exit code. SIGHUP reloads the bootstrap file. The options change what
// the process would use: the process passes none.
func Main(
	ctx context.Context, args []string, stdout, stderr io.Writer, lookupEnv func(string) (string, bool), build Build,
	changes ...Option,
) int {
	hup := make(chan os.Signal, 1)
	signal.Notify(hup, syscall.SIGHUP)

	defer signal.Stop(hup)

	reload := make(chan struct{}, 1)

	// the forwarder ends with its own context and is joined before Main returns
	fwdCtx, stopForward := context.WithCancel(ctx)

	var forwarder sync.WaitGroup

	forwarder.Go(func() { forwardSignals(fwdCtx, hup, reload) })

	defer func() {
		stopForward()
		forwarder.Wait()
	}()

	opts := &Options{
		Args:   args,
		Stdout: stdout,
		Stderr: stderr,
		Build:  build,
		Load:   bootstrap.LoadOptions{LookupEnv: lookupEnv, ReadFile: os.ReadFile},
		Reload: reload,
	}
	for _, change := range changes {
		change(opts)
	}

	return run(ctx, opts)
}

// hardStop returns the shutdown context: it is not derived from runCtx, and it ends when a stop request comes after
// the first one. The first request is the one that ends runCtx (a signal), or an internal failure that started the
// shutdown before any signal; the watcher of the next request (newSignals) starts as soon as runCtx ends, so that
// no request is lost while the relay is busy. release ends the context and joins the watcher; armed waits for the
// watcher.
func hardStop(
	runCtx context.Context, newSignals func(context.Context) (context.Context, context.CancelFunc),
) (context.Context, func(), func()) {
	hard, endHard := context.WithCancel(context.WithoutCancel(runCtx))
	watcherDone := make(chan struct{})
	armedCh := make(chan struct{})

	stopWatching := context.AfterFunc(runCtx, func() {
		defer close(watcherDone)

		next, stop := newSignals(runCtx)
		defer stop()

		close(armedCh)

		select {
		case <-next.Done():
			endHard()
		case <-hard.Done():
		}
	})

	release := func() {
		endHard()

		if !stopWatching() {
			<-watcherDone // the watcher started: it ends now that hard is done
		}
	}

	// armed waits until the watcher of the next request exists, when runCtx has ended (the watcher is then on its
	// way): the shutdown starts with the next request already watched.
	armed := func() {
		if runCtx.Err() != nil {
			<-armedCh
		}
	}

	return hard, release, armed
}

// signalContext watches the next SIGINT or SIGTERM: it ends when one arrives.
func signalContext(parent context.Context) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.WithoutCancel(parent), os.Interrupt, syscall.SIGTERM)
}

// forwardSignals turns every signal of in into a reload request: requests that arrive while one waits are merged.
func forwardSignals(ctx context.Context, in <-chan os.Signal, out chan<- struct{}) {
	for {
		select {
		case <-in:
			select {
			case out <- struct{}{}:
			default:
			}
		case <-ctx.Done():
			return
		}
	}
}

// run starts the relay proxy on a version 2 bootstrap file and returns the exit code of the process. A cancelled ctx
// is the request to stop (SIGTERM): the readiness fails first, then the streams and the listeners close, then the
// core drains. A file that is not valid, or is not version 2, starts nothing.
func run(ctx context.Context, opts *Options) int {
	logger := slogkit.NewDefault(slogkit.WithWriter(opts.Stderr))

	// the service logger goes into the context once: start-up, the run and the shutdown pull it from there
	ctx = logctx.With(ctx, logger.Slog)

	if opts.RouteLibraryLogs != nil {
		opts.RouteLibraryLogs(logger.Slog)
	}

	// one strict parse decides: --version does not excuse an unknown flag, and --help wins over --version
	line, err := cmdline.Parse(opts.Args)
	if err != nil {
		//nolint:errcheck // best-effort CLI/report output write
		_, _ = fmt.Fprintf(opts.Stderr, "semaphore: %v\n\n%s", err, cmdline.Usage())

		return exitUsage
	}

	if line.Help {
		//nolint:errcheck // best-effort CLI/report output write
		_ = cmdline.WriteUsage(opts.Stdout) // a closed stdout leaves nothing to report to

		return 0
	}

	if line.Version {
		//nolint:errcheck // best-effort CLI/report output write
		_, _ = fmt.Fprint(opts.Stdout, cmdline.VersionText(opts.Build))

		return 0
	}

	overrides := line.Overrides

	cfg, err := bootstrap.Load(overrides, opts.Load)
	if err != nil {
		logFatal(ctx, "configuration error", slogkit.Err(err))

		return 1
	}

	err = logger.Update(logFormat(cfg.Observability.Logging.Format), cfg.Observability.Logging.Level)
	if err != nil {
		logFatal(ctx, "configuration error", slogkit.Err(err))

		return 1
	}

	if !cfg.Server.HideBanner {
		//nolint:errcheck // best-effort CLI/report output write
		_, _ = fmt.Fprintf(opts.Stdout, banner+"\n", opts.Build.Version)
	}

	logger.Slog.LogAttrs(ctx, slog.LevelInfo, "crypto mode", slog.Bool("fips140", fips140.Enabled()))

	rel, err := start(ctx, cfg, opts)
	if err != nil {
		logFatal(ctx, "impossible to start Semaphore", slogkit.Err(err))

		return 1
	}

	return rel.wait(ctx, loaderOf(overrides, opts.Load), opts)
}

// loaderOf reads the file again with the overrides of the command line: a reload applies the same flags as the start.
func loaderOf(overrides *bootstrap.Overrides, load bootstrap.LoadOptions) func() (*bootstrap.Config, error) {
	return func() (*bootstrap.Config, error) { return bootstrap.Load(overrides, load) }
}

// logFormat maps the format of the file to the one of the logger: "text" is logfmt.
func logFormat(format string) string {
	if format == logFormatText {
		return "logfmt"
	}

	return format
}

// logFatal logs the message at the fatal level.
func logFatal(ctx context.Context, msg string, attrs ...slog.Attr) {
	logctx.From(ctx).LogAttrs(ctx, slogkit.LevelFatal, "fatal error in relay proxy",
		append([]slog.Attr{slog.String("reason", msg)}, attrs...)...)
}

// closeStreamsOfFailedStart closes the streams of a start that failed with a context that is alive (a cancelled one
// would not wait for their workers), within [startFailureCloseBound]. Streams that do not stop in time are named in
// one warning for the whole set: they end by themselves when their delivery returns.
func closeStreamsOfFailedStart(ctx context.Context, streams *corehttp.Streams) {
	closeCtx, endClose := context.WithTimeout(context.WithoutCancel(ctx), startFailureCloseBound)
	defer endClose()

	err := streams.Close(closeCtx)
	if err != nil {
		logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn, "the streams did not stop before the bound of a failed start",
			slog.Duration("bound", startFailureCloseBound), slogkit.Err(err))
	}
}

// start builds the core, the streams and the server from the file and starts them. The core and the server run until
// [relay.wait] stops them. It owns nothing when it returns an error.
func start(ctx context.Context, cfg *bootstrap.Config, opts *Options) (*relay, error) {
	logger := logctx.From(ctx)

	settings, err := corehttp.SettingsWithSecrets(cfg, opts.Build.Version, opts.Load)
	if err != nil {
		return nil, fmt.Errorf("server settings: %w", err)
	}

	metrics, err := newMetrics(cfg, opts.Build.Version)
	if err != nil {
		return nil, err
	}

	streams, err := newStreams(ctx, cfg, metrics)
	if err != nil {
		return nil, err
	}

	// OpenTelemetry starts before the core: the clients of the core are built with its providers
	getenv := environmentOf(opts)
	otelService := startTelemetry(ctx, &settings.Telemetry, getenv)

	deps := coreDeps(opts, logger, streams, metrics, getenv)
	deps.Tracing = otelService.Providers()

	// the lifetime of the core and of the server ends with their own stop, not with the signal
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))

	core, err := relaycore.New(runCtx, cfg, &deps)
	if err != nil {
		cancel()

		// the streams close first, then the telemetry
		closeStreamsOfFailedStart(ctx, streams)

		stopTelemetry(ctx, otelService)

		return nil, fmt.Errorf("core: %w", err)
	}

	failedCtx, fail := context.WithCancel(context.WithoutCancel(ctx))

	rel := &relay{
		core:        core,
		otel:        otelService,
		streams:     streams,
		ready:       corehttp.NewReadiness(core, corehttp.WaitForSegmentStores(cfg.EffectiveWaitForStores())),
		log:         logger,
		failedCtx:   failedCtx,
		fail:        fail,
		runCancel:   cancel,
		drainWait:   opts.DrainWait,
		withTimeout: opts.WithTimeout,
		withWindow:  opts.WithExporterWindow,
		onDraining:  opts.OnDraining,
		// the loader fills both with their defaults
		drainDelay: time.Duration(*cfg.Server.Shutdown.DrainDelay),
		timeout:    time.Duration(*cfg.Server.Shutdown.Timeout),
	}

	serverOpts := append([]api.Option{api.WithOtelService(otelService), api.WithExit(rel.fail)}, opts.ServerOptions...)

	serverCfg := &corehttp.Config{
		Settings: &settings, Logger: logger, Streams: streams, Metrics: metrics, Readiness: rel.ready,
		SpanAttributes: cfg.Observability.Tracing.SpanAttributes.Lists(),
		SpanRefusals:   cfg.Observability.Tracing.SpanAttributes.Refusals(),
		Usage:          core.Usage(),
		UsageStore:     core.UsageReaders(),
	}

	server, err := corehttp.New( //nolint:contextcheck // the routes are built once, not per request
		core,
		serverCfg,
		serverOpts...)
	if err != nil {
		rel.drainDelay = 0 // the start failed: there is no traffic to drain

		shutdownErr := rel.Shutdown(context.WithoutCancel(ctx))
		if shutdownErr != nil {
			rel.log.LogAttrs(ctx, slog.LevelWarn, "shutdown after a failed start did not finish cleanly",
				slogkit.Err(shutdownErr))
		}

		return nil, fmt.Errorf("server: %w", err)
	}

	rel.server = &server

	rel.loops.Go(func() {
		runErr := core.Run(runCtx)
		if runErr != nil {
			if errors.Is(runErr, relaycore.ErrStartFailed) && !errors.Is(runErr, connectcheck.ErrStartCheck) {
				// the consumer told the sources and their causes in one line at the bound: not told again here
				logger.LogAttrs(
					runCtx,
					slog.LevelError,
					"the core stopped: the start failed (the flag sources are named above)",
				)
			} else {
				logger.LogAttrs(runCtx, slog.LevelError, "the core stopped", slogkit.Err(runErr))
			}

			rel.fail()
		}
	})
	rel.loops.Go(func() { server.StartWithContext(runCtx) })

	return rel, nil
}

// Shutdown stops the relay in order and returns the errors of the steps. ctx is the shutdown context: it is not
// derived from the signal context, and ending it (the second signal) stops the relay hard: the error then says so,
// also when nothing was left to cut.
//
//  1. the readiness answers 503 shutting-down while the listeners stay open;
//  2. the drain delay: the relay keeps serving, so that the load balancers stop sending traffic;
//  3. from here the timeout bounds the traffic: the change streams close, so that their clients let the server drain;
//  4. the HTTP servers stop gracefully, the requests in flight finish (the timeout bounds this step);
//  5. the exporters and the notifiers drain what they hold, side by side in a window of their own (the longest drain
//     deadline of the exporters, or the drain timeout of the notifiers when that is longer, not what is left of the
//     timeout): a healthy exporter is never cut while its window is open, a notification call that is still running
//     when the window ends is cancelled, and a second signal ends it at once;
//  6. the core stops: the loops end, the state is written, the stores are released, within what was left of the
//     timeout when the servers stopped (the window of the exporters and notifiers does not use any of it);
//  7. OpenTelemetry stops last, so that the spans of the steps above are exported, with a bound of its own (3 s, not
//     taken from the timeout); a second signal ends it at once.
//
// The longest shutdown is the drain delay, plus the timeout, plus the drain window, plus 3 s.
// When the timeout ends first the servers close, the requests still in flight are cut and the error says so.
func (r *relay) Shutdown(ctx context.Context) error {
	r.ready.BeginShutdown()
	r.log.LogAttrs(ctx, slog.LevelInfo, "shutdown: readiness off, /readyz answers 503")

	if r.onDraining != nil {
		r.onDraining(ctx)
	}

	r.drain(ctx)

	withTimeout := r.withTimeout
	if withTimeout == nil {
		withTimeout = context.WithTimeout
	}

	stopCtx, cancel := withTimeout(ctx, r.timeout)
	defer cancel()

	errs := make([]error, 0, stopSteps)

	errs = append(
		errs,
		r.closeStreams(stopCtx),
	)

	if r.server != nil {
		errs = append(
			errs,
			r.stopServer(stopCtx),
		)
	}

	// the servers are stopped: the events of the last requests are in, and the exporters drain in a window of their own
	// what is left of the timeout now: the clock of the timeout does not run during the window of the exporters
	remaining := r.timeout
	if deadline, bounded := stopCtx.Deadline(); bounded {
		remaining = max(time.Until(deadline), 0)
	}

	errs = append(errs, r.drainEvents(ctx))

	// stage 3 gets that, from now: a fresh context of the shutdown, so that the exporters took nothing from it
	restCtx, endRest := withTimeout(ctx, remaining)
	defer endRest()

	errs = append(errs, r.stopCore(restCtx))

	r.runCancel()

	errs = append(errs, r.joinLoops(restCtx))

	// last, with a fresh bound: a collector that does not answer takes nothing from the steps above
	stopTelemetry(ctx, r.otel)

	// a hard stop is one whatever it found left to cut: with an idle relay every step above can succeed on an ended
	// context, and the exit code must not depend on which of them noticed
	if ctx.Err() != nil {
		errs = append(errs, fmt.Errorf("%w: %w", errStoppedByRequest, context.Cause(ctx)))
	}

	err := errors.Join(errs...)
	if err != nil {
		r.log.LogAttrs(
			context.WithoutCancel(ctx),
			slog.LevelError,
			"shutdown: stopped hard, what was cut is listed above",
			slogkit.Err(err),
		)
	}

	return err
}

// newMetrics makes the metrics of the file: none (the zero value) when the file turns them off.
func newMetrics(cfg *bootstrap.Config, version string) (*metric.Metrics, error) {
	if enabled := cfg.Observability.Metrics.Enabled; enabled != nil && !*enabled {
		return &metric.Metrics{}, nil
	}

	metrics, err := metric.NewMetrics(metric.MetricsOpts{
		Version: version, EnableBulkMetricFlagNames: cfg.Observability.Metrics.PerFlagLabels,
		DisableInProcessEvaluation: !cfg.Server.InProcessEvaluation.Enabled,
	})
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errMetricsSetup, err)
	}

	return metrics, nil
}

// newStreams builds the change streams of the file that are on, with their series when there are metrics. A
// transport that is off has no service, no worker and no series.
func newStreams(
	ctx context.Context, cfg *bootstrap.Config, metrics *metric.Metrics,
) (*corehttp.Streams, error) {
	conf := &cfg.Server.Streams
	enabled := corehttp.Transports{SSE: conf.SSEOn(), Websocket: conf.WebsocketOn()}

	logStreams(ctx, &cfg.Server)
	logClientModes(ctx, cfg)

	// the workers outlive the start: only their profiler labels come from ctx
	streams := corehttp.NewStreamsFor(ctx, enabled, streamOptions(cfg, logctx.From(ctx))...)

	if metrics.Enabled() && (enabled.SSE || enabled.Websocket) {
		_, err := metric.NewStreams(metrics.Registry, streams.Stats, transports(enabled)...)
		if err == nil && enabled.Websocket {
			_, err = metric.NewWebsocketBroadcast(metrics.Registry, streams.WebsocketStats)
		}

		if err != nil {
			closeStreamsOfFailedStart(ctx, streams)

			return nil, fmt.Errorf("%w: %w", errMetricsSetup, err)
		}
	}

	return streams, nil
}

// transports lists the transports that are on, for the series of the streams.
func transports(enabled corehttp.Transports) []stream.Transport {
	var out []stream.Transport

	if enabled.SSE {
		out = append(out, stream.TransportSSE)
	}

	if enabled.Websocket {
		out = append(out, stream.TransportWebsocket)
	}

	return out
}

// logClientModes tells, when in-process evaluation is off, which settings of the file are not applied: the limits of
// the data collector, and the events that no client can send to the exporters.
func logClientModes(ctx context.Context, cfg *bootstrap.Config) {
	if cfg.Server.InProcessEvaluation.Enabled {
		return
	}

	log := logctx.From(ctx)

	if cfg.Server.Collector != (bootstrap.Collector{}) {
		log.LogAttrs(ctx, slog.LevelWarn,
			"server.collector is not applied: server.inProcessEvaluation is off and the data collector is not served")
	}

	var evaluation, tracking []string

	for name := range cfg.Exporters {
		switch cfg.Exporters[name].EventType {
		case events.EventTypeUsage:
		case events.EventTypeTracking:
			tracking = append(tracking, name)
		default:
			evaluation = append(evaluation, name)
		}
	}

	if len(evaluation) > 0 {
		slices.Sort(evaluation)
		log.LogAttrs(ctx, slog.LevelInfo,
			"the data collector is off (server.inProcessEvaluation): the events of the exporters come from the "+
				"evaluations of the relay only", slog.Any("exporters", evaluation))
	}

	if len(tracking) > 0 {
		slices.Sort(tracking)
		log.LogAttrs(ctx, slog.LevelWarn,
			"tracking exporters are configured and receive nothing: tracking events arrive only through the data "+
				"collector, which server.inProcessEvaluation turns on", slog.Any("exporters", tracking))
	}
}

// logStreams tells which change streams the relay serves, and that the rest of the block has no effect when both are
// off.
func logStreams(ctx context.Context, server *bootstrap.Server) {
	log := logctx.From(ctx)
	conf := &server.Streams
	attrs := []slog.Attr{slog.Bool("sse", conf.SSEOn()), slog.Bool("websocket", conf.WebsocketOn())}

	ignored := slog.Any("notApplied", unusedStreamSettings(server))

	if conf.NoneOn() {
		log.LogAttrs(
			ctx,
			slog.LevelInfo,
			"change streams are off: the other server.streams settings have no effect",
			append(attrs, ignored)...)

		return
	}

	log.LogAttrs(ctx, slog.LevelInfo, "change streams", attrs...)

	if len(unusedStreamSettings(server)) > 0 {
		log.LogAttrs(ctx, slog.LevelWarn,
			"server.streams settings have no effect: their stream is off or not advertised", ignored)
	}
}

// unusedStreamSettings names the settings of server.streams that the file gives and that nothing uses.
func unusedStreamSettings(server *bootstrap.Server) []string {
	conf := &server.Streams
	none, given := conf.NoneOn(), server.StreamsGiven()

	var names []string

	for _, setting := range []struct {
		name   string
		unused bool
	}{
		{"server.streams.maxConnections", none && given.MaxConnections},
		{"server.streams.maxConnectionsPerKey", none && conf.MaxConnectionsPerKey != nil},
		{"server.streams.maxAnonymousConnections", none && conf.MaxAnonymousConnections != nil},
		{"server.streams.reconnectMin", none && given.ReconnectMin},
		{"server.streams.reconnectMax", none && given.ReconnectMax},
		{"server.streams.allowedOrigins", !conf.WebsocketOn() && len(conf.AllowedOrigins) > 0},
		{
			"server.streams.sse.inactivityDelaySec",
			(!conf.SSEOn() || conf.SSE.PublicURL == "") && conf.SSE.InactivityDelaySec != 0,
		},
	} {
		if setting.unused {
			names = append(names, setting.name)
		}
	}

	return names
}

// streamOptions are the options of the change streams: the cap and the reconnect window of the file (with the
// defaults when it leaves them unset).
func streamOptions(cfg *bootstrap.Config, logger *slog.Logger) []stream.Option {
	streams := &cfg.Server.Streams

	maxStreams, reconnectMin, reconnectMax := bootstrap.DefaultMaxStreams,
		bootstrap.DefaultReconnectMinimum, bootstrap.DefaultReconnectMax

	if streams.MaxConnections != nil {
		maxStreams = *streams.MaxConnections
	}

	if streams.ReconnectMin != nil {
		reconnectMin = time.Duration(*streams.ReconnectMin)
	}

	if streams.ReconnectMax != nil {
		reconnectMax = time.Duration(*streams.ReconnectMax)
	}

	opts := []stream.Option{
		stream.WithMaxStreams(maxStreams), stream.WithReconnectWindow(reconnectMin, reconnectMax),
		stream.WithLogger(logger),
		// the definitions of the flags (targeting rules, variations) go to the clients of a stream only where the relay
		// already serves them
		stream.WithFlagDetails(cfg.Server.InProcessEvaluation.Enabled),
	}

	// unset, the limits are derived from the cap by the limiter
	if streams.MaxConnectionsPerKey != nil {
		opts = append(opts, stream.WithMaxStreamsPerKey(*streams.MaxConnectionsPerKey))
	}

	if streams.MaxAnonymousConnections != nil {
		opts = append(opts, stream.WithMaxAnonymousStreams(*streams.MaxAnonymousConnections))
	}

	return opts
}

// wait serves until ctx is cancelled (a signal) or the relay failed, applies the reloads meanwhile, then shuts down.
// The shutdown runs on a new context that the signal does not cancel: only the second signal does (it is the
// context of a new signal watcher), and that is the hard stop. It returns the exit code.
func (r *relay) wait(ctx context.Context, load func() (*bootstrap.Config, error), opts *Options) int {
	code := 0

	newSignals := opts.ShutdownContext
	if newSignals == nil {
		newSignals = signalContext
	}

	// the watcher of the second stop request starts the moment the run context ends, whatever the loop is doing
	shutdownCtx, release, armed := hardStop(ctx, newSignals)
	defer release()

	for done := false; !done; {
		select {
		case <-ctx.Done():
			done = true
		case <-r.failedCtx.Done():
			// nothing serves any more: the drain delay would only keep a failed relay alive
			r.drainDelay = 0
			code, done = 1, true
		case <-opts.Reload:
			r.reload(ctx, load)
		}
	}

	armed()

	if r.Shutdown(shutdownCtx) != nil {
		code = 1
	}

	return code
}

// reload applies the file again: only what the core says is live changes, the rest is named in the status.
func (r *relay) reload(ctx context.Context, load func() (*bootstrap.Config, error)) {
	cfg, err := load()
	if err == nil {
		err = r.core.Reload(cfg)
	}

	if err != nil {
		r.log.LogAttrs(
			ctx,
			slog.LevelError,
			"the reload of the bootstrap file was refused, the relay keeps its settings",
			slogkit.Err(err),
		)

		return
	}

	r.log.LogAttrs(
		ctx,
		slog.LevelInfo,
		"reload queued: the outcome is logged by the engine (runtime reload) and shown in the status",
	)
}

// drain keeps serving for the drain delay: it ends early when ctx ends (the second signal).
func (r *relay) drain(ctx context.Context) {
	if r.drainDelay <= 0 || ctx.Err() != nil {
		// no delay, or the shutdown is already a hard stop: new streams are refused all the same
		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = r.streams.Drain(ctx, 0, nil)

		return
	}

	r.log.LogAttrs(ctx, slog.LevelInfo, "shutdown: draining, still serving", slog.Duration("drainDelay", r.drainDelay))

	wait := r.drainWait
	if wait == nil {
		wait = sleepContext
	}

	// the streams close one by one over the delay, each at a moment of its own, so that their clients come back to the
	// other replicas spread over it and not at the same instant; the waits add up to the delay
	err := r.streams.Drain(ctx, r.drainDelay, wait)
	if err != nil {
		r.log.LogAttrs(
			context.WithoutCancel(ctx),
			slog.LevelWarn,
			"shutdown: the drain delay was cut short",
			slogkit.Err(err),
		)
	}
}

// sleepContext waits for d or for ctx.
func sleepContext(ctx context.Context, d time.Duration) error {
	if ctxwait.Sleep(ctx, d) != nil {
		return fmt.Errorf("drain: %w", ctx.Err())
	}

	return nil
}

// drainEvents is the step that flushes the exporters and the notifiers, side by side. Its window is the longest drain
// deadline of the exporters (or the drain timeout of the notifiers, when longer), from the end of the servers,
// whatever is left of the timeout; ctx is the shutdown context, so the second signal ends it. An exporter that is cut
// is counted, with the events that were not confirmed delivered, in one warning; the exit code is not changed.
func (r *relay) drainEvents(ctx context.Context) error {
	withWindow := r.withWindow
	if withWindow == nil {
		withWindow = context.WithTimeout
	}

	window, cancel := withWindow(ctx, r.core.DrainWindow())
	defer cancel()

	report, err := r.core.DrainEvents(window)
	if err != nil {
		return fmt.Errorf("exporters: %w", err)
	}

	cut := 0

	for _, drained := range report.Drained {
		if drained.Cut {
			cut++
		}
	}

	if cut > 0 || report.Undelivered > 0 {
		// the owner's rule: a warning, and the exit code stays what the rest of the shutdown made it
		r.log.LogAttrs(
			context.WithoutCancel(ctx), slog.LevelWarn, msgUndelivered,
			slog.Int("exportersCut", cut), slog.Int64("notConfirmedDelivered", report.Undelivered))

		return nil
	}

	r.log.LogAttrs(ctx, slog.LevelInfo, "shutdown: exporters drained")

	return nil
}

// closeStreams is the step that closes the change streams.
func (r *relay) closeStreams(ctx context.Context) error {
	err := r.streams.Close(ctx)
	if err != nil {
		r.log.LogAttrs(
			context.WithoutCancel(ctx),
			slog.LevelError,
			"shutdown: change streams did not close",
			slogkit.Err(err),
		)

		return fmt.Errorf("streams: %w", err)
	}

	r.log.LogAttrs(ctx, slog.LevelInfo, "shutdown: change streams closed")

	return nil
}

// stopServer is the step that stops the HTTP servers gracefully.
func (r *relay) stopServer(ctx context.Context) error {
	err := r.server.Shutdown(ctx)
	if err != nil {
		r.log.LogAttrs(context.WithoutCancel(ctx), slog.LevelError, "shutdown: API server did not stop gracefully",
			slogkit.Err(err))

		return fmt.Errorf("api server: %w", err)
	}

	r.log.LogAttrs(ctx, slog.LevelInfo, "shutdown: API server stopped")

	return nil
}

// stopCore is the step that flushes the event queues, stops the engine and writes the state.
func (r *relay) stopCore(ctx context.Context) error {
	err := r.core.Shutdown(ctx)
	if err != nil {
		r.log.LogAttrs(
			context.WithoutCancel(ctx),
			slog.LevelError,
			"shutdown: core did not stop cleanly",
			slogkit.Err(err),
		)

		return fmt.Errorf("core: %w", err)
	}

	r.log.LogAttrs(ctx, slog.LevelInfo, "shutdown: core stopped, events flushed and state written")

	return nil
}

// joinLoops waits for the core and the server to return, within the shutdown deadline: the core joins its state
// writer, and a write that the disk does not finish must not keep the process from exiting. What did not stop ends
// with the process.
func (r *relay) joinLoops(ctx context.Context) error {
	err := r.loops.Wait(ctx)
	if err == nil {
		return nil // nothing was started, or every loop returned
	}

	r.log.LogAttrs(context.WithoutCancel(ctx), slog.LevelError,
		"the loops of the relay did not stop within the shutdown deadline, the process exits without them")

	return fmt.Errorf("%w: %w", errLoopsNotStopped, err)
}

// wireStreams makes the core feed the streams: it broadcasts the changes, and after every swap it closes the streams of
// the clients that the new runtime does not entitle anymore, before the changes of the swap are queued.
func wireStreams(deps *relaycore.Deps, streams *corehttp.Streams) {
	before := deps.Broadcast
	deps.Broadcast = func(change flagruntime.Change) {
		if before != nil {
			before(change)
		}

		streams.Broadcast(change)
	}

	next := deps.Hooks.AfterSwap
	deps.Hooks.AfterSwap = func(ctx context.Context, rt *flagruntime.Runtime) {
		streams.Revalidate(ctx, rt)

		if next != nil {
			next(ctx, rt)
		}
	}
}

// coreDeps are the dependencies of the core that the startup wiring gives it: the logger, the secrets, the streams and
// the registry of the metrics.
func coreDeps(
	opts *Options, logger *slog.Logger, streams *corehttp.Streams, metrics *metric.Metrics, getenv func(string) string,
) relaycore.Deps {
	deps := opts.Deps
	deps.Logger = logger
	deps.Secrets = opts.Load

	deps.Getenv = getenv

	// the name of the machine is read once, here, and handed down
	if deps.Hostname == "" {
		//nolint:errcheck // hostname is optional metadata; empty string is valid fallback
		deps.Hostname, _ = os.Hostname()
	}

	wireStreams(&deps, streams)

	if metrics.Enabled() {
		deps.Registerer = metrics.Registry
	}

	return deps
}

// environmentOf is the environment that the relay reads for OpenTelemetry: the Getenv of the dependencies when the
// caller set one, else the lookup of the environment that Main was given (the process reads its own only in main.go),
// else the variables of the process.
func environmentOf(opts *Options) func(string) string {
	switch {
	case opts.Deps.Getenv != nil:
		return opts.Deps.Getenv
	case opts.Load.LookupEnv != nil:
		lookup := opts.Load.LookupEnv

		return func(name string) string {
			value, _ := lookup(name)

			return value
		}
	default:
		return os.Getenv
	}
}

// startTelemetry starts OpenTelemetry from the settings of the bootstrap file and the OTEL_* variables, and makes its
// providers the process-wide ones: the startup wiring is the only place that does. A failure is logged and the relay
// goes on without that signal, as OpenTelemetry is not mandatory.
func startTelemetry(
	ctx context.Context, settings *opentelemetry.Settings, getenv func(string) string,
) *opentelemetry.OtelService {
	logger := logctx.From(ctx)

	// the endpoint and the sampler of the bootstrap file go to the environment that the SDK reads, once, before Init
	opentelemetry.ExportEnvironment(getenv, settings)

	service := opentelemetry.NewOtelService(opentelemetry.WithGetenv(getenv))
	// the start of the relay may end before the service does
	ctx = context.WithoutCancel(ctx)

	err := service.InitMetrics(ctx, settings)
	if err != nil {
		logger.LogAttrs(ctx, slog.LevelError,
			"error while initializing OTel metrics, continuing without OTel metrics", slogkit.Err(err))
	}

	err = service.Init(ctx, settings)
	if err != nil {
		logger.LogAttrs(ctx, slog.LevelError,
			"error while initializing OTel, continuing without tracing enabled", slogkit.Err(err))

		return &service
	}

	service.Install(ctx)

	return &service
}

// stopTelemetry flushes and stops OpenTelemetry within its own bound. A stop that gives up is one warning (spans may
// be lost), never a failure of the shutdown.
func stopTelemetry(ctx context.Context, service *opentelemetry.OtelService) {
	logger := logctx.From(ctx)

	// derived from the shutdown context: the timeout of the servers does not end it, so a spent budget does not skip the
	// flush, but the second signal does
	bounded, cancel := context.WithTimeout(ctx, stopTelemetryBound)
	defer cancel()

	err := service.Stop(bounded)
	if err == nil {
		return
	}

	if bounded.Err() != nil {
		logger.LogAttrs(context.WithoutCancel(ctx), slog.LevelWarn,
			"OpenTelemetry did not stop in time: the spans and metrics that were not exported are lost",
			slog.Duration("bound", stopTelemetryBound), slogkit.Err(err))

		return
	}

	logger.LogAttrs(context.WithoutCancel(ctx), slog.LevelError, "impossible to stop OpenTelemetry", slogkit.Err(err))
}
