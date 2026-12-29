package api

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"maps"
	"net/http"
	"net/http/pprof"
	"slices"
	"strconv"
	"strings"

	"github.com/blackbirdworks/huma-middleware/middleware/etag"
	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humago"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
	"github.com/blackbirdworks/semaphore/internal/relay/configsync"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/manifest"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/weborigin"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

// documentedPort is the port of the main listener that the committed API document names.
const documentedPort = 1031

// routeSet is the router of one listener and the huma API that describes and serves its operations.
type routeSet struct {
	// docsOrigin is the origin that the Swagger UI page may call next to its own, see [connectAlso].
	docsOrigin string
	api        huma.API
	mux        *http.ServeMux
	// patterns are the routes of the mux (method and path, as registered), in the order of the registration.
	patterns []string
}

// discardWriter drops the response.
type discardWriter struct{ header http.Header }

// noUsage is the source of a server without a usage store: every read finds no exporter.
type noUsage struct{}

// Handle registers a route. It is the only place that registers on the mux: every route of the listener, the ones of
// huma (it registers its operations and its documents through [routeSet.HandleFunc]) included, is recorded here, so
// that the routes a listener serves are known, not inferred from the documents.
func (rs *routeSet) Handle(pattern string, handler http.Handler) {
	if pattern == docsPagePattern && rs.docsOrigin != "" {
		handler = connectAlso(handler, rs.docsOrigin)
	}

	rs.patterns = append(rs.patterns, pattern)
	rs.mux.Handle(pattern, handler)
}

// HandleFunc registers a route, for huma.
func (rs *routeSet) HandleFunc(pattern string, h func(http.ResponseWriter, *http.Request)) {
	rs.Handle(pattern, http.HandlerFunc(h))
}

// ServeHTTP serves the request with the routes.
func (rs *routeSet) ServeHTTP(w http.ResponseWriter, r *http.Request) { rs.mux.ServeHTTP(w, r) }

// routes are the recorded routes, sorted.
func (rs *routeSet) routes() []string {
	out := slices.Clone(rs.patterns)
	slices.Sort(out)

	return out
}

// newRouteSet builds an empty route set. docsOrigin is the origin of the main listener, which the Swagger UI page may
// call, empty for none.
func (s *Server) newRouteSet(docs bool, docsOrigin string) *routeSet {
	set := &routeSet{mux: http.NewServeMux(), docsOrigin: docsOrigin}
	// what no route serves, a request with a method that the route does not serve included, is a 404.
	set.Handle("/", helper.Handle(func(http.ResponseWriter, *http.Request) error { return helper.ErrNotFound },
		s.settings.Debug))

	if docs {
		// the documented entry point of the Swagger UI.
		set.Handle("GET /swagger/{$}", http.RedirectHandler("/swagger/index.html", http.StatusFound))
	}

	set.api = humago.New(set, newHumaConfig(s.settings.Debug, docs))

	return set
}

// mergeOpenAPI adds the operations and the schemas of src to dst.
func mergeOpenAPI(dst, src *huma.OpenAPI) {
	maps.Copy(dst.Paths, src.Paths)

	known := dst.Components.Schemas.Map()
	for name, schema := range src.Components.Schemas.Map() {
		if _, ok := known[name]; !ok {
			known[name] = schema
		}
	}
}

// locateOperations says where the operations of the main listener are served, as the Swagger UI would call them on
// the ops listener: each names the public URL of the main listener as its server, or the main listener in its
// description when the setting is not there. The paths that the ops listener serves too are left alone.
func (s *Server) locateOperations(client, ops *huma.OpenAPI) {
	where := "port " + strconv.Itoa(s.settings.Port)
	if s.settings.Mode == ServerModeUnixSocket {
		where = "unix socket"
	}

	for path, item := range client.Paths {
		if _, both := ops.Paths[path]; both {
			continue
		}

		for _, operation := range []*huma.Operation{item.Get, item.Post} {
			switch {
			case operation == nil:
			case s.settings.MainPublicURL != "":
				operation.Servers = []*huma.Server{{URL: s.settings.MainPublicURL}}
			default:
				operation.Description = strings.TrimSpace(operation.Description +
					"\n\nServed by the main listener (" + where + "), not by the ops listener.")
			}
		}
	}
}

// primeDocs makes huma render the documents now. huma renders them on the first request and keeps them in a
// variable that the handlers share without a lock: rendering them before the listener starts, once everything is
// registered, leaves the concurrent requests nothing to write.
func primeDocs(mux http.Handler) {
	for _, path := range []string{
		"/swagger/openapi.json", "/swagger/openapi-3.0.json", "/swagger/openapi.yaml", "/swagger/openapi-3.0.yaml",
	} {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, path, http.NoBody)
		if err != nil {
			continue
		}

		mux.ServeHTTP(discardWriter{header: http.Header{}}, req)
	}
}

func (w discardWriter) Header() http.Header { return w.header }

func (discardWriter) Write(p []byte) (int, error) { return len(p), nil }

func (discardWriter) WriteHeader(int) {}

// register serves a typed operation with huma, with the middleware of the operation (they run in order).
func register[I, O any](
	routes *routeSet, operationConf *huma.Operation, handler func(context.Context, *I) (*O, error),
	humaMiddleware ...func(huma.Context, func(huma.Context)),
) {
	// the operation of the caller is not changed: huma registers a copy.
	operation := *operationConf
	operation.Middlewares = append(operation.Middlewares, humaMiddleware...)
	// the error responses are documented with the body the relay proxy sends, not huma's RFC 9457 model.
	errorStatuses := operation.Errors
	operation.Errors = nil
	huma.Register(routes.api, operation, handler)
	// huma documents a validation error (422) and a default error on its own: the relay proxy answers neither
	// (its handlers decode and refuse what they get), the document lists the statuses of the operation only.
	item := routes.api.OpenAPI().Paths[operation.Path]
	for _, opItem := range []*huma.Operation{item.Get, item.Post} {
		if opItem != nil && opItem.OperationID == operation.OperationID {
			delete(opItem.Responses, "default")
			delete(opItem.Responses, "422")

			for _, status := range errorStatuses {
				opItem.Responses[statusKey(status)] = errorResponse(routes.api, http.StatusText(status))
			}
		}
	}
}

// raw serves an operation without huma: the handler is a [http.Handler] (the hot path of the evaluation, the
// streams, the endpoint that reads its body itself), the operation is only documented, from the same types.
// pattern is the route of the mux, the parameters of the path are read with [http.Request.PathValue].
func (rs *routeSet) raw(op *huma.Operation, pattern string, h http.Handler, mws ...middleware.Func) {
	rs.api.OpenAPI().AddOperation(op)
	rs.Handle(op.Method+" "+pattern, middleware.Chain(h, mws...))
}

// userKeyAuth is the authentication of the keys of the flag sets. Resolve is the one routing rule of a key; the
// validator of the huma routes that read the flag set from the context is derived from it.
func (s *Server) userKeyAuth() (middleware.ResolvingKeyAuth, error) {
	resolve := func(key string) (service.FlagSet, bool) {
		manager := s.flagSets()
		if manager == nil || manager.IsDefaultFlagSet() {
			return nil, s.keys.KeyExists(key)
		}

		flagset, err := manager.FlagSet(key)
		if err == nil {
			return flagset, true
		}

		// An admin key is no key of a client route: it is refused here with the answer of an unknown key, so that
		// the main port does not tell a right admin key from a wrong one.
		return nil, false
	}

	auth, err := middleware.NewResolvingKeyAuth(middleware.KeyAuthConfig{
		Skipper: func() bool { return !s.keys.AuthenticationEnabled() },
		// a request without a key is served by the public flags of the runtime, when there are some: the
		// resolver answers "no flag set" for an empty key otherwise.
		AllowAnonymous: true,
		Resolve:        resolve,
		// no handler reads a context value of the authentication: the routes hand the flag set over as a parameter
		// or look it up from the key, so the validator only decides.
		Validator: func(ctx context.Context, key string) (context.Context, bool) {
			_, ok := resolve(key)

			return ctx, ok
		},
	})
	if err != nil {
		return middleware.ResolvingKeyAuth{}, fmt.Errorf("the authentication of the user keys: %w", err)
	}

	return auth, nil
}

func (s *Server) adminKeyAuth() middleware.KeyAuth {
	return middleware.NewKeyAuth(middleware.KeyAuthConfig{
		Skipper:        nil,
		AllowAnonymous: false,
		Resolve:        nil,
		Validator: func(ctx context.Context, key string) (context.Context, bool) {
			return ctx, s.keys.AdminKeyExists(key)
		},
	})
}

// initRoutes builds the routers of the listeners and their middleware. The main port serves what a client SDK calls,
// nothing else but the health and the probes (always served): the evaluation, the streams of changes and the data
// collector. The ops listener, only when there is one, serves everything else (the admin API, the info, the metrics,
// the profiler, the API documents and the manifest) and the health and the probes too. Without an ops listener the
// others are not served at all.
func (s *Server) initRoutes() error {
	userAuth, err := s.userKeyAuth()
	if err != nil {
		return err
	}

	client := s.newRouteSet(false, "")

	err = s.addClientRoutes(client, userAuth)
	if err != nil {
		return err
	}

	s.addHealthRoutes(client)

	if !s.httpMetricsSet {
		s.httpMetricsMw = s.httpMetrics()
		s.httpMetricsSet = true
	}

	httpMetrics := s.httpMetricsMw

	s.apiHandler = s.apiChain(client, httpMetrics)
	s.listenerRoutes.Main = client.routes()

	if s.settings.MonitoringPort == 0 {
		return nil
	}

	var docsOrigin string

	if s.settings.Swagger && s.settings.MainPublicURL != "" {
		// the origin goes into the content security policy of the Swagger UI page
		docsOrigin, err = weborigin.Parse(s.settings.MainPublicURL)
		if err != nil {
			return fmt.Errorf("reading the public URL of the main listener: %w", err)
		}
	}

	ops := s.newRouteSet(s.settings.Swagger, docsOrigin)
	s.addOpsRoutes(ops, userAuth)

	if s.settings.Swagger {
		// no server is advertised: the requests of the Swagger UI go to the origin of the page, whatever scheme
		// and host an ingress serves it with.
		ops.api.OpenAPI().Info.Version = s.settings.Version
		// one document describes the whole API: the operations of both listeners, served by the ops listener.
		s.locateOperations(client.api.OpenAPI(), ops.api.OpenAPI())
		mergeOpenAPI(ops.api.OpenAPI(), client.api.OpenAPI())
		primeDocs(ops)
	}

	s.monitoringHandler = s.monitoringChain(ops, httpMetrics)
	s.listenerRoutes.Ops = ops.routes()

	return nil
}

// addClientRoutes registers the endpoints a client SDK calls: the OFREP evaluation, always, then the routes of GO
// Feature Flag when in-process evaluation is on, and the streams of flag changes that are on.
func (s *Server) addClientRoutes(routes *routeSet, userAuth middleware.ResolvingKeyAuth) error {
	api := routes.api
	debug := s.settings.Debug

	providers := s.tracingProviders()
	s.configGate = configsync.NewGate().
		WithMinInterval(s.settings.ConfigSyncMinInterval).
		WithTelemetry(s.logger, providers)
	cFlagEvalOFREP := ofrep.NewOFREPEvaluate(
		s.flagSets(),
		s.services.Metrics,
		s.settings.OfrepEventStream,
		ofrep.WithLegacyMetadataOnly(s.settings.DisableSemaphoreMetadata),
		ofrep.WithConfigGate(s.configGate),
		ofrep.WithTracing(providers),
		ofrep.WithMaxBodyBytes(s.settings.EvaluationMaxBodyBytes),
		ofrep.WithExposeErrors(debug),
		ofrep.WithAllowContextDateTime(s.settings.AllowContextDateTime),
	)

	if s.settings.InProcessEvaluation {
		s.addGoFeatureFlagRoutes(routes, userAuth)
	}

	// /ofrep/v1: OpenFeature Remote Evaluation Protocol
	routes.raw(
		optionalKey(userAuth, operationOFREPBulk(api)),
		"/ofrep/v1/evaluate/flags",
		userAuth.Resolved(cFlagEvalOFREP.BulkEvaluateResolved, debug),
	)
	routes.raw(optionalKey(userAuth, operationOFREPEval(api)), "/ofrep/v1/evaluate/flags/{flagKey}",
		userAuth.Resolved(cFlagEvalOFREP.EvaluateResolved, debug))

	return s.addStreamRoutes(routes, userAuth.KeyAuth)
}

// addGoFeatureFlagRoutes registers the routes of GO Feature Flag, which are not part of OFREP: the evaluation, the
// flag change, the data collector and the flag configuration. Their handlers and limits are built here only.
func (s *Server) addGoFeatureFlagRoutes(routes *routeSet, userAuth middleware.ResolvingKeyAuth) {
	api := routes.api
	debug := s.settings.Debug
	traced := semaphore.WithTracing(s.tracingProviders())
	exposed := semaphore.WithExposeErrors(debug)
	dateOption := semaphore.WithAllowContextDateTime(s.settings.AllowContextDateTime)
	bodyLimit := semaphore.WithMaxBodyBytes(s.settings.EvaluationMaxBodyBytes)

	cAllFlags := semaphore.NewAllFlags(s.flagSets(), s.services.Metrics, traced, bodyLimit, dateOption, exposed)
	cFlagEval := semaphore.NewFlagEval(s.flagSets(), s.services.Metrics, traced, bodyLimit, exposed, dateOption)
	cEvalDataCollector := semaphore.NewCollectEvalData(
		s.flagSets(), s.services.Metrics, collectorEventLimit(s.settings.CollectorMaxEvents), traced).
		WithLogEnabled(s.logger.Enabled).
		WithMaxInFlightBytes(s.settings.CollectorMaxInFlightBytes)
	cFlagChangeAPI := semaphore.NewAPIFlagChange(s.flagSets())

	op := optionalKey(userAuth, operationAllFlags(api))
	routes.raw(op, "/v1/allflags", userAuth.Resolved(cAllFlags.HandlerResolved, debug))
	op = optionalKey(userAuth, operationFlagEval(api))
	routes.raw(op, "/v1/feature/{flagKey}/eval", userAuth.Resolved(cFlagEval.HandlerResolved, debug))

	collector := optionalKey(userAuth, operationCollector())
	semaphore.BodyOpts(collector, s.readTimeout, collectorLimit(s.settings.CollectorMaxBodyBytes))
	register(routes, collector, cEvalDataCollector.Handle, userAuth.HumaKeyOnly())
	setRequestBody(api, collector.OperationID, jsonBody(api,
		"List of flag evaluation that be passed to the data exporter", true, model.CollectEvalDataRequest{}))

	// the flag change is a GET: the default of the library (GET and HEAD hold a tag) is the right one
	register(
		routes,
		optionalKey(userAuth, operationFlagChange()),
		cFlagChangeAPI.Handle,
		userAuth.HumaKeyOnlyValidated(etag.Policy{}),
	)

	s.addFlagConfigurationRoute(routes, userAuth, traced, exposed)
}

// addStreamRoutes registers the streams of flag changes that are on: the SSE, the websocket and its legacy alias. A
// stream that is off has no route and no handler.
func (s *Server) addStreamRoutes(routes *routeSet, userAuth middleware.KeyAuth) error {
	api := routes.api
	debug := s.settings.Debug
	authorize := middleware.StreamAuthorizer(s.keys, s.flagSets(), debug)

	if !s.settings.DisableWebsocket {
		cWsFlagChange, err := semaphore.NewWsFlagChange(
			s.services.WebsocketService, s.flagSets(), semaphore.WithPingInterval(s.settings.WebsocketPingInterval),
			semaphore.WithAllowedOrigins(s.settings.WebsocketAllowedOrigins))
		if err != nil {
			return fmt.Errorf("creating the websocket stream handler: %w", err)
		}

		routes.raw(
			optionalKey(userAuth, operationWebsocket(api, false, s.settings.InProcessEvaluation)),
			"/stream/v1/ws/flag/change",
			helper.Handle(cWsFlagChange.Handler, debug),
			authorize,
			middleware.StreamLimiter(s.services.StreamLimiter, stream.TransportWebsocket, s.keys),
		)
		routes.raw(
			optionalKey(userAuth, operationWebsocket(api, true, s.settings.InProcessEvaluation)),
			"/ws/v1/flag/change",
			helper.Handle(cWsFlagChange.LegacyHandler, debug),
			authorize,
			middleware.StreamLimiter(s.services.StreamLimiter, stream.TransportWebsocket, s.keys),
			middleware.DeprecatedAlias("/stream/v1/ws/flag/change"),
		)
	}

	if !s.settings.DisableSSE {
		cSSEFlagChange := semaphore.NewSSEFlagChange(s.services.SSEService, s.flagSets()).
			WithLogEnabled(s.logger.Enabled)

		routes.raw(
			optionalKey(userAuth, operationSSE(api)),
			"/stream/v1/sse/flag/change",
			helper.Handle(cSSEFlagChange.Handler, debug),
			authorize,
			middleware.StreamLimiter(s.services.StreamLimiter, stream.TransportSSE, s.keys),
		)
	}

	return nil
}

// addOpsRoutes registers the endpoints of the ops listener: the admin API (behind the admin key), the manifest for
// the OpenFeature tooling (behind the key of a flag set), the health, the info, the probes, the metrics and, when
// the setting is on, the profiler.
func (s *Server) addOpsRoutes(routes *routeSet, userAuth middleware.ResolvingKeyAuth) {
	api := routes.api
	adminAuth := s.adminKeyAuth()
	debug := s.settings.Debug

	traced := semaphore.WithTracing(s.tracingProviders())
	cRetrieverRefresh := semaphore.NewForceFlagsRefresh(s.flagSets(), s.services.Metrics, traced)
	cValidateFlags := semaphore.NewValidateFlags(
		s.settings.Version, s.services.Metrics, s.settings.ValidateFlags, traced)
	cManifest := manifest.NewManifest(s.flagSets(), s.services.Metrics, traced)

	// /admin/v1
	register(routes, operationRefresh(), cRetrieverRefresh.Handle, adminAuth.Huma())
	routes.raw(operationValidate(api), "/admin/v1/flags/validate", helper.Handle(cValidateFlags.Handler, debug),
		adminAuth.HTTP())

	// /admin/v1/usage: the counters that the usage exporters wrote to their store, read with the usage package
	s.addUsageRoutes(routes, adminAuth)

	// /openfeature/v0: the tooling of OpenFeature, not a client SDK call
	register(routes, optionalKey(userAuth, operationManifest()), cManifest.GetManifest, userAuth.HumaKeyOnly())

	// the health and the probes are served by both listeners: to serve them on the main listener only, drop this
	// call (the API document keeps describing them, the main listener registers the operations too).
	s.addHealthRoutes(routes)

	info := semaphore.NewInfo(s.services.MonitoringService)

	register(routes, operationInfo(), func(ctx context.Context, in *struct{}) (*semaphore.InfoOutput, error) {
		out, err := info.Handle(ctx, in)
		if err != nil {
			return nil, fmt.Errorf("info: %w", err)
		}

		out.Body.Listeners = s.certs.snapshot()

		described := s.otelService.Describe(&s.settings.Telemetry)
		out.Body.OpenTelemetry = &described

		return out, nil
	})

	// the document lists the routes that are on, so each operation is added where its route is
	if s.services.Metrics.Enabled() {
		api.OpenAPI().AddOperation(operationMetrics())

		gatherer := s.services.Metrics.Gatherer(s.settings.ExposeLegacyMetrics)

		h := promhttp.HandlerFor(gatherer, promhttp.HandlerOpts{DisableCompression: true})
		if !s.settings.ExposeLegacyMetrics {
			h = promhttp.InstrumentMetricHandler(s.services.Metrics.Registry, h)
		}

		routes.Handle("GET /metrics", h)
	}

	if s.settings.Pprof {
		api.OpenAPI().AddOperation(operationPprof())

		const prefix = "/debug/pprof"
		for name, handler := range map[string]http.HandlerFunc{
			"/{$}":          pprof.Index,
			"/cmdline":      pprof.Cmdline,
			"/profile":      pprof.Profile,
			"/symbol":       pprof.Symbol,
			"/trace":        pprof.Trace,
			"/allocs":       pprof.Handler("allocs").ServeHTTP,
			"/block":        pprof.Handler("block").ServeHTTP,
			"/goroutine":    pprof.Handler("goroutine").ServeHTTP,
			"/heap":         pprof.Handler("heap").ServeHTTP,
			"/mutex":        pprof.Handler("mutex").ServeHTTP,
			"/threadcreate": pprof.Handler("threadcreate").ServeHTTP,
		} {
			routes.Handle("GET "+prefix+name, handler)
		}

		routes.Handle("POST "+prefix+"/symbol", http.HandlerFunc(pprof.Symbol))
	}
}

// addHealthRoutes registers the health and the probes: the routes that both listeners serve.
func (s *Server) addHealthRoutes(routes *routeSet) {
	register(routes, operationHealth(), semaphore.NewHealth(s.services.MonitoringService).Handle)
	s.addProbeRoutes(routes)
}

// addProbeRoutes documents /livez, /readyz and /startupz and serves them. /livez answers while the process serves; the
// other two are served only when the monitoring service has [service.Probes] (the config v2 runtime). They
// need no API key.
func (s *Server) addProbeRoutes(routes *routeSet) {
	doc := routes.api.OpenAPI()
	doc.AddOperation(operationLivez())
	doc.AddOperation(operationReadyz())
	doc.AddOperation(operationStartupz())

	if s.services.MonitoringService == nil {
		return
	}

	probes := s.services.MonitoringService.Probes()
	if !probes.Served() {
		return
	}

	routes.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) {
		if probes.Live == nil {
			writeProbe(w, http.StatusOK, model.LiveResponse{Live: true, Reason: ""})

			return
		}

		code, body := probes.Live()
		writeProbe(w, code, body)
	})
	routes.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		code, body := probes.Ready()
		writeProbe(w, code, body)
	})
	routes.HandleFunc("GET /startupz", func(w http.ResponseWriter, _ *http.Request) {
		code, body := probes.Started()
		writeProbe(w, code, body)
	})
}

func writeProbe(w http.ResponseWriter, code int, body any) {
	data, err := jsonkit.Marshal(body)
	if err != nil {
		http.Error(w, "internal error", http.StatusInternalServerError)

		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	//nolint:errcheck // best-effort HTTP response write; client may have disconnected
	_, _ = w.Write(data)
}

// OpenAPI returns the OpenAPI document of the relay proxy, generated from the operations it registers.
func OpenAPI() (*huma.OpenAPI, error) {
	// a server with all the optional endpoints, on one listener: its router holds every operation.
	srv := &Server{settings: documentedSettings(), logger: nilguard.Discard()}

	userAuth, err := srv.userKeyAuth()
	if err != nil {
		return nil, err
	}

	client := srv.newRouteSet(false, "")

	err = srv.addClientRoutes(client, userAuth)
	if err != nil {
		return nil, err
	}

	srv.addHealthRoutes(client)

	ops := srv.newRouteSet(true, "")
	srv.addOpsRoutes(ops, userAuth)
	// this server has no metrics to serve: the committed document describes their route all the same
	ops.api.OpenAPI().AddOperation(operationMetrics())
	srv.locateOperations(client.api.OpenAPI(), ops.api.OpenAPI())
	mergeOpenAPI(ops.api.OpenAPI(), client.api.OpenAPI())

	return ops.api.OpenAPI(), nil
}

// OpenAPIJSON returns the OpenAPI document as it is committed in the OpenAPI fixture: indented JSON, with a newline at
// the end.
func OpenAPIJSON() ([]byte, error) {
	document, err := OpenAPI()
	if err != nil {
		return nil, err
	}

	doc, err := json.Marshal(document, jsonkit.Indented("  "))
	if err != nil {
		return nil, fmt.Errorf("impossible to encode the OpenAPI document: %w", err)
	}

	return append(doc, '\n'), nil
}

// documentedSettings are the settings of the server that describes every endpoint.
func documentedSettings() Settings {
	return Settings{Pprof: true, Swagger: true, InProcessEvaluation: true, Port: documentedPort}
}

// collectorLimit is the largest body of the data collector: the setting, or the default when it is not set.
func collectorLimit(configured int64) int64 {
	if configured <= 0 {
		return semaphore.DefaultCollectorMaxBodyBytes
	}

	return configured
}

// collectorEventLimit is the most events in one request of the data collector: the setting, or the default when it is
// not set.
func collectorEventLimit(configured int) int {
	if configured <= 0 {
		return semaphore.DefaultCollectorMaxEvents
	}

	return configured
}

func (noUsage) UsageReader(context.Context, string) (*usage.Client, string, error) {
	return nil, "", service.ErrNoUsageStore
}

func (noUsage) UsageKind(string) string { return "" }

func (noUsage) FlagKeys(string) ([]string, bool) { return nil, false }

// addUsageRoutes registers the usage endpoints of the admin API. They are always registered, so that the API document
// does not depend on the exporters, which a reload changes: with no exporter that writes usage to a store they
// answer 404.
func (s *Server) addUsageRoutes(routes *routeSet, adminAuth middleware.KeyAuth) {
	source := s.usage
	if source.readers == nil {
		source.readers = noUsage{}
	}

	if source.flags == nil {
		source.flags = noUsage{}
	}

	if source.now == nil {
		source.now = clock.Now
	}

	read := semaphore.NewUsageRead(source.readers, source.flags, source.now)

	register(routes, operationUsageTotals(), read.Totals, adminAuth.Huma())
	register(routes, operationUsageFlag(), read.Flag, adminAuth.Huma())
	register(routes, operationUsageLast(), read.Last, adminAuth.Huma())
	register(routes, operationUsageUnused(), read.Unused, adminAuth.Huma())
}

// addFlagConfigurationRoute registers POST /v1/flag/configuration, which the in-process providers of GO Feature Flag
// read. The body is bounded like the other bodies of the API.
func (s *Server) addFlagConfigurationRoute(
	routes *routeSet, userAuth middleware.ResolvingKeyAuth, traced, exposed semaphore.Option,
) {
	cFlagConfiguration := semaphore.NewAPIFlagConfiguration(s.flagSets(), s.services.Metrics, traced, exposed)

	// the configuration is read through a POST (GO Feature Flag answers 304 to it): this route, and no other, names
	// POST for the validator, so no other route can answer 304 to a POST
	// the option list is a constant that the library accepts, so the error cannot happen; were it to, the zero policy
	// (GET and HEAD) would answer the POST with a full body and never a 304, and TestConditionalRoutes_* would fail
	//nolint:errcheck // constant option list cannot fail; covered by TestConditionalRoutes_*
	readPOST, _ := etag.NewPolicy(etag.WithMethods(http.MethodPost))

	configuration := optionalKey(userAuth, operationFlagConfiguration())
	semaphore.BodyOpts(configuration, s.readTimeout, helper.MaxBodyBytes)
	register(routes, configuration, cFlagConfiguration.Handle, userAuth.HumaKeyOnlyValidated(readPOST))
	setRequestBody(routes.api, configuration.OperationID, jsonBody(routes.api,
		"List of flags to get the configuration from.", false, semaphore.FlagConfigurationRequest{}))
}
