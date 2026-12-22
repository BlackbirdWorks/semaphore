package api

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/tlscert"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

// gracefulShutdownTimeout is the time given to in-flight requests to complete when the servers are stopped.
const gracefulShutdownTimeout = 5 * time.Second

// defaultReadTimeout is how long the server waits for a request to be read, its body included (a defence against
// slow clients). WithReadTimeout changes it.
const defaultReadTimeout = 30 * time.Second

// defaultReadHeaderTimeout is how long a client has to send the request line and the headers: a client that trickles
// them holds a connection and a goroutine (slowloris).
const defaultReadHeaderTimeout = 10 * time.Second

// defaultWriteTimeout is the WriteTimeout of the API listener: net/http counts it from the end of the request headers,
// so it bounds the rest of the request body (ReadTimeout allows 30 seconds of it), the handler and the write. A
// client that does not read its answer is cut off. The streams clear it.
const defaultWriteTimeout = 60 * time.Second

// defaultIdleTimeout is how long a kept-alive connection may stay silent between two requests. Without it net/http
// uses ReadTimeout (30 seconds): a client that polls slower than that, and a load balancer that keeps its idle
// connections longer (60 seconds is the usual default), would open a new connection, and pay a new handshake, for each
// request. It is above both.
const defaultIdleTimeout = 120 * time.Second

// otelStopBound bounds the stop of an OpenTelemetry service that the server owns (none was handed in): a collector that
// does not answer must not hold the shutdown for long. It does not come out of the budget of the drain.
const otelStopBound = 3 * time.Second

// opsOnlyEndpoints are what only the ops listener serves.
const opsOnlyEndpoints = "/admin/v1/*, /info, /metrics, /debug/pprof/*, /swagger/* and /openfeature/v0/manifest"

// serveOptions is how a listener speaks: cleartext HTTP/1.1 by default, plus HTTP/2 over cleartext (h2c), or TLS with
// HTTP/1.1 and, when http2 is set, HTTP/2 (h2).
type serveOptions struct {
	tls   *tls.Config
	h2c   bool
	http2 bool
	// writeTimeout is the WriteTimeout of the http.Server: net/http sets the write deadline of each request itself,
	// without a cost per request. Zero or less sets none.
	writeTimeout time.Duration
}

// StartWithContext starts the server and stops it when ctx is done.
func (s *Server) StartWithContext(ctx context.Context) {
	defer close(s.stopped)

	s.shutdown.started.Store(true)

	if s.stopWasRequested() {
		return
	}

	// The server owns no signal handler: the process does, so that it can fail the readiness probe before the
	// listeners close. Stop ends s.stopCtx, which cancels ctx and gracefully shuts down the servers below.
	// The watcher is installed before anything slow runs, so that a stop reaches the initialisation too.
	runCtx := ctx

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	stopWatching := context.AfterFunc(s.stopCtx, cancel) //nolint:contextcheck // the stop request is no child of ctx
	defer stopWatching()

	// Initialize OpenTelemetry before starting configGate and listeners so providers exist when routes build.
	s.initTelemetry(ctx)

	// The flag source checks that requests ask for run on a non-cancellable base of the caller context: a bulk
	// evaluation still in flight while the servers drain gets its check even if StartWithContext's ctx is cancelled.
	// Checks end deterministically via endGate once serve returns.
	gateCtx, endGate := context.WithCancel(context.WithoutCancel(runCtx))
	gateDone := make(chan struct{})

	go func() {
		defer close(gateDone)

		err := s.configGate.Run(gateCtx)
		if err != nil {
			s.logger.LogAttrs(
				gateCtx, slog.LevelWarn, "the flag sources check gate does not run again", slogkit.Err(err))
		}
	}()

	defer func() {
		endGate()
		<-gateDone
	}()

	// one line at the start, always: whether OpenTelemetry is on, and how
	s.otelService.LogStart(logctx.With(ctx, s.logger), &s.settings.Telemetry)

	if s.startupStep != nil {
		s.startupStep(ctx)
	}

	// from here a stop is answered by the servers themselves, which end promptly: Shutdown may wait for them
	s.shutdown.serving.Store(true)

	if s.stopWasRequested() {
		return
	}

	switch s.settings.Mode {
	case ServerModeUnixSocket:
		s.startUnixSocketServer(ctx)
	default:
		s.startAsHTTPServer(ctx)
	}
}

// closeInjectedListeners closes caller-injected listeners once.
func (s *Server) closeInjectedListeners() {
	s.shutdown.closeListeners.Do(func() {
		for _, listener := range []net.Listener{s.listener, s.monitoringListener} {
			if listener != nil {
				//nolint:errcheck // best-effort close of caller-injected listener on shutdown
				_ = listener.Close()
			}
		}
	})
}

// stopWasRequested reports whether Stop or Shutdown ran; the listeners that the server was given are closed then,
// nothing will serve on them.
func (s *Server) stopWasRequested() bool {
	if s.stopCtx.Err() == nil {
		return false
	}

	s.closeInjectedListeners()

	return true
}

// startUnixSocketServer launch the API server as a unix socket.
func (s *Server) startUnixSocketServer(ctx context.Context) {
	socketPath := s.settings.UnixSocketPath

	mode := DefaultUnixSocketMode
	if s.settings.UnixSocketMode != nil {
		mode = *s.settings.UnixSocketMode
	}

	// the certificate of the ops listener is read before the socket is created
	monitoringOpts, err := s.monitoringOptions(ctx)
	if err != nil {
		s.failTLS(ctx, err)

		return
	}

	s.logOpsListener(ctx)

	// the listeners share one context: the failure of either ends the other
	ctx, stopServing := s.startOpsServer(ctx, monitoringOpts)
	defer stopServing()

	listener, err := ListenUnix(ctx, socketPath, mode)
	if err != nil {
		s.logger.LogAttrs(ctx, slogkit.LevelFatal, "Error creating Unix listener",
			slog.String("path", socketPath), slogkit.Err(err))
		s.exit()

		return
	}

	defer func() {
		// the graceful shutdown already closes the listener
		closeErr := listener.Close()
		if closeErr != nil && !errors.Is(closeErr, net.ErrClosed) {
			s.logger.LogAttrs(
				context.WithoutCancel(ctx),
				slog.LevelError,
				"error closing unix socket listener",
				slogkit.Err(closeErr),
			)
		}
	}()

	s.logger.LogAttrs(ctx, slog.LevelInfo,
		"Starting semaphore relay proxy as unix socket...",
		slog.String("socket", socketPath),
		slog.String("mode", mode.String()),
		slog.String("version", s.settings.Version))

	err = s.serve(ctx, s.apiHandler, listener, serveOptions{writeTimeout: s.writeTimeout}, "api")
	if err != nil {
		s.logger.LogAttrs(ctx, slogkit.LevelFatal, "Error starting relay proxy as unix socket", slogkit.Err(err))
		s.exit()
	}
}

// startAsHTTPServer launch the API server.
func (s *Server) startAsHTTPServer(ctx context.Context) {
	// the certificates are read before anything binds: a bad pair, of either listener, stops the start
	apiOpts, err := s.serveOptions(ctx, "api", s.settings.TLS, s.settings.EnableH2C)
	if err != nil {
		s.failTLS(ctx, err)

		return
	}

	apiOpts.writeTimeout = s.writeTimeout

	monitoringOpts, err := s.monitoringOptions(ctx)
	if err != nil {
		s.failTLS(ctx, err)

		return
	}

	s.logOpsListener(ctx)

	ctx, stopServing := s.startOpsServer(ctx, monitoringOpts)
	defer stopServing()

	address := net.JoinHostPort(s.settings.Host, strconv.Itoa(s.settings.Port))
	s.logger.LogAttrs(ctx, slog.LevelInfo,
		"Starting semaphore relay proxy ...",
		slog.String("address", address),
		slog.String("version", s.settings.Version))

	// serve blocks until ctx is cancelled and the graceful shutdown has drained the connections.
	listener, err := s.listenOn(ctx, address, s.listener)
	if err == nil {
		err = s.serve(ctx, s.apiHandler, listener, apiOpts, "api")
	}

	if err != nil {
		s.logger.LogAttrs(ctx, slogkit.LevelFatal, "Error starting relay proxy", slogkit.Err(err))
		s.exit()
	}
}

// startOpsServer starts the ops server when an ops port is configured. It returns a context that the main listener
// serves with and a stop function: the failure of either listener, or the stop function, cancels that context, so that
// the other listener ends and the caller does not wait for ever. The stop function waits for the ops server.
func (s *Server) startOpsServer(ctx context.Context, opts serveOptions) (context.Context, func()) {
	serveCtx, cancelServe := context.WithCancel(ctx)
	if !s.isMonitoringPortConfigured() {
		return serveCtx, cancelServe
	}

	var wg sync.WaitGroup

	wg.Go(func() {
		defer cancelServe()

		s.startMonitoringServer(serveCtx, opts)
	})

	return serveCtx, func() {
		cancelServe()
		wg.Wait()
	}
}

// listenOn returns the listener the server was given, or else listens on the address.
func (s *Server) listenOn(ctx context.Context, address string, given net.Listener) (net.Listener, error) {
	if given != nil {
		return given, nil
	}

	listen := s.listen
	if listen == nil {
		listen = (&net.ListenConfig{}).Listen
	}

	listener, err := listen(ctx, "tcp", address)
	if err != nil {
		return nil, fmt.Errorf("listen on %s: %w", address, err)
	}

	return listener, nil
}

// failTLS logs a certificate that can not be loaded and ends the start.
func (s *Server) failTLS(ctx context.Context, err error) {
	s.logger.LogAttrs(ctx, slogkit.LevelFatal, "Error loading the TLS certificate of the relay proxy", slogkit.Err(err))
	s.exit()
}

// monitoringOptions is [Server.serveOptions] of the ops listener, cleartext HTTP/1.1 when none is configured.
func (s *Server) monitoringOptions(ctx context.Context) (serveOptions, error) {
	if !s.isMonitoringPortConfigured() {
		return serveOptions{}, nil
	}

	return s.serveOptions(ctx, "ops", s.settings.MonitoringTLS, false)
}

// serveOptions reads the certificate of a TLS listener (or generates it) and returns how the listener speaks. A nil
// tls is cleartext. name is the role of the listener, "api" or "ops".
func (s *Server) serveOptions(ctx context.Context, name string, settings *TLS, h2c bool) (serveOptions, error) {
	if settings == nil {
		return serveOptions{h2c: h2c}, nil
	}

	store, err := s.certificateStore(ctx, name, settings)
	if err != nil {
		return serveOptions{}, fmt.Errorf("tls: %w", err)
	}

	info := store.Info()
	s.recordCertificate(name, &info)

	minVersion := settings.MinVersion
	if minVersion == 0 {
		minVersion = tls.VersionTLS12
	}

	return serveOptions{
		tls:   store.TLSConfig(minVersion),
		http2: settings.HTTP2,
	}, nil
}

// certificateStore builds the store of one of the three sources: the files, the pair of secrets, or a generated
// certificate when the listener names neither.
func (s *Server) certificateStore(ctx context.Context, name string, settings *TLS) (*tlscert.Store, error) {
	switch {
	case settings.CertFile != "":
		return s.filesStore(ctx, name, settings)
	case settings.CertPEM != "":
		store, err := tlscert.NewStatic([]byte(settings.CertPEM), []byte(settings.KeyPEM.Reveal()))
		if err != nil {
			return nil, fmt.Errorf("cert and key: %w", err)
		}

		return store, nil
	}

	return s.selfSignedStore(ctx, name, settings)
}

func (s *Server) filesStore(ctx context.Context, name string, settings *TLS) (*tlscert.Store, error) {
	// store is set before the first handshake can reload: OnReload runs on a handshake
	var store *tlscert.Store

	store, err := tlscert.New(tlscert.Config{
		Now:      settings.Now,
		CertFile: settings.CertFile,
		KeyFile:  settings.KeyFile,
		OnReload: func(err error) {
			if err == nil {
				s.logger.LogAttrs(ctx, slog.LevelInfo, "tls certificate reloaded",
					slog.String("certFile", settings.CertFile))

				// /info and the expiry gauge follow the pair now in use
				info := store.Info()
				s.recordCertificate(name, &info)

				return
			}

			s.logger.LogAttrs(ctx, slog.LevelError, "tls certificate reload failed, keeping the last good one",
				slogkit.Err(err))

			if s.services.Metrics != nil {
				s.services.Metrics.IncTLSReloadFailure()
			}
		},
	})
	if err != nil {
		return nil, fmt.Errorf("certificate files: %w", err)
	}

	return store, nil
}

func (s *Server) selfSignedStore(ctx context.Context, name string, settings *TLS) (*tlscert.Store, error) {
	store, err := tlscert.NewSelfSigned(tlscert.SelfSignedConfig{
		Now:      settings.Now,
		BindHost: settings.BindHost,
		Hosts:    settings.Hosts,
		OnRenew: func(info tlscert.Info) {
			s.recordCertificate(name, &info)
			s.logger.LogAttrs(ctx, slog.LevelInfo, "self-signed tls certificate renewed",
				slog.String("listener", name), slog.String("fingerprintSha256", info.Fingerprint),
				slog.Time("notAfter", info.NotAfter))
		},
		OnRenewError: func(renewErr error) {
			s.logger.LogAttrs(ctx, slog.LevelError,
				"self-signed tls certificate not renewed: the current one stays in use, the next try is in a minute",
				slog.String("listener", name), slogkit.Err(renewErr))
		},
	})
	if err != nil {
		return nil, fmt.Errorf("self-signed certificate: %w", err)
	}

	info := store.Info()
	s.logger.LogAttrs(ctx, slog.LevelWarn,
		"listener serves a generated self-signed tls certificate: clients that do not pin it cannot verify the server",
		slog.String("listener", name), slog.String("fingerprintSha256", info.Fingerprint),
		slog.Any("names", info.Names), slog.Time("notAfter", info.NotAfter))

	return store, nil
}

// recordCertificate keeps what /info says of the certificate of a listener, and its expiry metric.
func (s *Server) recordCertificate(name string, info *tlscert.Info) {
	s.certs.set(&model.ListenerInfo{
		Name: name, Source: string(info.Source), Fingerprint: info.Fingerprint, Certificate: info.PEM,
		Names: info.Names, NotBefore: info.NotBefore, NotAfter: info.NotAfter,
	})

	if s.services.Metrics != nil {
		s.services.Metrics.SetTLSCertificateExpiry(name, info.NotAfter)
	}
}

// serve serves the handler on the listener until ctx is done, then it gracefully shuts the server down: the
// connections get gracefulShutdownTimeout to complete. With h2c, HTTP/2 over cleartext (prior knowledge) is served
// next to HTTP/1.1; without it the server keeps net/http's default (HTTP/1.1 only).
func (s *Server) serve(
	ctx context.Context, h http.Handler, listener net.Listener, opts serveOptions, serverName string,
) error {
	counter := &requestCounter{}

	srv := &http.Server{
		Handler:  counter.wrap(h),
		ErrorLog: slog.NewLogLogger(s.logger.Handler(), slog.LevelError),
		// ReadTimeout is a defence against slow clients (gosec G112). WriteTimeout is set on the API listener only
		// (the ops port serves long pprof profiles). net/http counts it from the end of the request headers and
		// sets it per request. The streams are long-lived and clear it: the SSE writer arms and clears its own
		// deadline around every write, and a hijacked WebSocket connection is outside the server's deadlines.
		ReadTimeout:  s.readTimeout,
		WriteTimeout: opts.writeTimeout,
		// the headers come at once from a client that is not an attack
		ReadHeaderTimeout: s.readHeaderTimeout,
		IdleTimeout:       s.idleTimeout,
		// the size of the request line and the headers, the API key of the request included: 1 MiB, the default of
		// net/http, stated here so that it does not change with the Go version. It also bounds a key that the relay
		// reads, hashes or compares. The body is not part of it.
		MaxHeaderBytes: http.DefaultMaxHeaderBytes,
	}

	if opts.h2c || opts.tls != nil {
		var p http.Protocols
		p.SetHTTP1(true)
		p.SetUnencryptedHTTP2(opts.h2c)
		p.SetHTTP2(opts.http2)
		srv.Protocols = &p
		srv.TLSConfig = opts.tls
	}

	// the shutdown goroutine ends when ctx is done or when Serve returned (the cancel below): a listener that
	// fails must not wait for an external shutdown before its error reaches the caller.
	gCtx, cancel := context.WithCancel(ctx)

	var wg sync.WaitGroup

	defer func() {
		cancel()
		wg.Wait()
	}()

	wg.Go(func() {
		<-gCtx.Done()

		shutdownCtx, cancelShutdown := s.shutdown.context(gCtx)
		defer cancelShutdown()

		err := srv.Shutdown(shutdownCtx)
		if err != nil {
			// the shutdown context ended: the requests still in flight are cut
			cut := int(counter.inFlight.Load())
			//nolint:errcheck // best-effort close during teardown or error rollback
			_ = srv.Close()

			s.shutdown.addCut(cut)

			// Only a request that was cut is an error. A connection that has no request (a keep-alive one that is
			// not idle yet) is closed at the hard stop and loses nothing.
			if cut == 0 {
				s.logger.LogAttrs(context.WithoutCancel(gCtx), slog.LevelDebug,
					"Server closed at the hard stop, no request in flight",
					slog.String("server", serverName), slogkit.Err(err))

				return
			}

			s.logger.LogAttrs(context.WithoutCancel(gCtx), slog.LevelError, "Error shutting down the server, cut",
				slog.String("server", serverName), slog.Int("inFlightRequests", cut), slogkit.Err(err))
		}
	})

	var err error
	if opts.tls != nil {
		err = srv.ServeTLS(listener, "", "")
	} else {
		err = srv.Serve(listener)
	}

	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve HTTP: %w", err)
	}

	return nil
}

func (s *Server) startMonitoringServer(ctx context.Context, opts serveOptions) {
	addressMonitoring := net.JoinHostPort(s.monitoringHost(), strconv.Itoa(s.settings.MonitoringPort))
	s.logger.LogAttrs(ctx, slog.LevelInfo,
		"Starting monitoring",
		slog.String("address", addressMonitoring))

	listener, err := s.listenOn(ctx, addressMonitoring, s.monitoringListener)
	if err == nil {
		err = s.serve(ctx, s.monitoringHandler, listener, opts, "monitoring")
	}

	if err != nil {
		s.logger.LogAttrs(ctx, slogkit.LevelFatal, "Error starting monitoring", slogkit.Err(err))
		s.exit()
	}
}

// Stop shuts the API server down.
// It waits for StartWithContext to return (servers drained) or for ctx to be done; a ctx without a deadline is
// bounded by [gracefulShutdownTimeout], so that a caller that passes [context.Background] does not wait for ever.
func (s *Server) Stop(ctx context.Context) {
	bounded, cancel := boundedStop(ctx, gracefulShutdownTimeout)
	defer cancel()

	err := s.Shutdown(bounded)
	if err != nil {
		s.logger.LogAttrs(bounded, slog.LevelWarn, "The API server did not shut down cleanly", slogkit.Err(err))
	}
}

// stopOtel flushes and stops the OpenTelemetry service that the server owns within its own bound. A stop that gives up
// is one warning (spans may be lost), never a failure of the shutdown.
func (s *Server) stopOtel(ctx context.Context) {
	bounded, cancel := context.WithTimeout(context.WithoutCancel(ctx), otelStopBound)
	defer cancel()

	err := s.otelService.Stop(bounded)
	if err == nil {
		return
	}

	logCtx := context.WithoutCancel(ctx)
	if bounded.Err() != nil {
		s.logger.LogAttrs(logCtx, slog.LevelWarn,
			"OpenTelemetry did not stop in time: the spans and metrics that were not exported are lost",
			slog.Duration("bound", otelStopBound), slogkit.Err(err))

		return
	}

	s.logger.LogAttrs(logCtx, slog.LevelError, "impossible to stop otel", slogkit.Err(err))
}

// boundedStop is ctx when it has a deadline, else ctx with the deadline of d.
func boundedStop(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if _, bounded := ctx.Deadline(); bounded {
		return ctx, func() {}
	}

	return context.WithTimeout(ctx, d)
}

// Shutdown stops the servers gracefully: the listeners close and the requests in flight finish. When ctx ends first
// the servers close hard, the requests still in flight are cut, and the error says so (it wraps [ErrCut]).
//
// OpenTelemetry stops here only when the server owns it. A service handed in with [WithOtelService] is stopped by its
// owner, last, after the core.
func (s *Server) Shutdown(ctx context.Context) error {
	err := s.drain(ctx)

	if !s.otelHandedIn {
		s.stopOtel(ctx)
	}

	return err
}

// drain stops the servers, see [Server.Shutdown].
func (s *Server) drain(ctx context.Context) error {
	s.shutdown.ctx.Store(&ctx)

	s.stop()

	// StartWithContext records that it started before it looks at stopCtx, and Shutdown closes stopCtx
	// before it looks at started: whichever comes second sees the other. A server that never started has nothing to
	// wait for, and a start that comes later returns at once because stopCtx is closed.
	if !s.shutdown.started.Load() {
		s.closeInjectedListeners()

		return nil
	}

	select {
	case <-s.stopped:
	case <-ctx.Done():
		s.logger.LogAttrs(
			context.WithoutCancel(ctx), slog.LevelError, "error stopping relay proxy", slogkit.Err(ctx.Err()))

		// Once the servers serve they close hard as soon as the context is done, which is prompt. While the
		// initialisation still runs nothing answers the stop: Shutdown does not wait for it.
		if s.shutdown.serving.Load() {
			<-s.stopped
		}

		return fmt.Errorf("%w: %d request(s) in flight: %w", ErrCut, s.shutdown.cutCount(), ctx.Err())
	}

	cut := s.shutdown.cutCount()
	if cut > 0 {
		return fmt.Errorf("%w: %d request(s) in flight", ErrCut, cut)
	}

	return nil
}

// monitoringHost is the host of the monitoring listener: its own when the settings give one, else the one of the API.
func (s *Server) monitoringHost() string {
	if s.settings.MonitoringHost != nil {
		return *s.settings.MonitoringHost
	}

	return s.settings.Host
}

// logOpsListener says at the start which endpoints are not served when there is no ops listener, and warns about a
// setting that asks for an ops feature without one.
func (s *Server) logOpsListener(ctx context.Context) {
	if s.isMonitoringPortConfigured() {
		return
	}

	s.logger.LogAttrs(
		ctx,
		slog.LevelInfo,
		"The ops listener is not configured: the main listener serves the client APIs, the health and the probes only, "+
			"the other ops endpoints are not served (define a listener with the role ops to serve them)",
		slog.String("notServed", opsOnlyEndpoints),
	)

	for _, ask := range []struct {
		name string
		set  bool
	}{{"the profiler (server.ops.pprof.enabled)", s.settings.Pprof}, {"the API documents (swagger)", s.settings.Swagger}} {
		if ask.set {
			s.logger.LogAttrs(ctx, slog.LevelWarn,
				"A setting needs the ops listener and none is configured, so it has no effect",
				slog.String("setting", ask.name))
		}
	}
}

// isMonitoringPortConfigured checks if the monitoring port is configured.
func (s *Server) isMonitoringPortConfigured() bool {
	return s.monitoringHandler != nil && s.settings.MonitoringPort > 0
}

func (s *Server) initTelemetry(ctx context.Context) {
	if s.otelHandedIn {
		return
	}

	err := s.otelService.Init(ctx, &s.settings.Telemetry)
	if err != nil {
		s.logger.LogAttrs(ctx, slog.LevelError,
			"error while initializing OTel, continuing without tracing enabled",
			slogkit.Err(err),
		)

		return
	}

	if s.otelService.TracerProvider() != nil || s.otelService.MeterProvider() != nil {
		//nolint:contextcheck // routes are built once; huma error transformer reads the request ctx
		err = s.initRoutes()
		if err != nil {
			s.logger.LogAttrs(ctx, slog.LevelError, "error while rebuilding the routes", slogkit.Err(err))
		}
	}

	if s.installGlobalTelemetry {
		s.otelService.Install(logctx.With(ctx, s.logger))
	}
}
