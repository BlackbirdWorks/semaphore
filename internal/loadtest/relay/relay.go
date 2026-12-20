// Package relay starts an in-process relay proxy for the benchmarks and the soak harness.
package relay

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

const (
	// readyTimeout is how long the relay proxy has to serve its first generation.
	readyTimeout = 15 * time.Second
	// readyPollInterval is the pause between two health requests of waitHealthy.
	readyPollInterval = 20 * time.Millisecond
	// roundsBuffer is the number of rounds of the engine that wait for Start to read them.
	roundsBuffer = 16
	// APIKey is the key of the flag set that the requests of the harness carry.
	APIKey = "loadtest" + "-key"

	connName    = "control"
	flagsKey    = "flags/flags.yaml"
	setKey      = "flagsets/loadtest.yaml"
	segmentsKey = "segments/segments.yaml"
	setName     = "loadtest"
	storeDir    = "store"
	sinkEnv     = "LOADTEST_SINK_URL"
)

var (
	errUnexpectedListenerAddr = errors.New("unexpected listener address type")
	errNotReady               = errors.New("the relay proxy did not serve its flags")
	errNotApplied             = errors.New("the engine did not apply the generation")
)

// Options configures Start.
type Options struct {
	// FlagsYAML is the flag configuration (see loadtest.FlagsYAML).
	FlagsYAML string
	// ExporterMode is the behaviour of the webhook sink the relay proxy exports to.
	// An empty value disables the exporter.
	ExporterMode loadtest.ExporterMode
	// TempDir is the directory the flag file directory is created in (default: os.TempDir()).
	TempDir string
	// FlushIntervalMs is the flush interval of the exporter (default 1000).
	FlushIntervalMs int64
	// MaxEventInMemory is the flush trigger of the exporter (default 100000).
	MaxEventInMemory int64
	// H2C makes the relay proxy accept HTTP/2 over cleartext; only with Listen.
	H2C bool
	// Listen enables the real HTTP server on a free loopback port (needed for the soak).
	Listen bool
	// ReadySeconds bounds the wait for the first generation to be applied, in seconds (default 15): a very large
	// fleet needs more, above all with the race detector. It is a small integer to keep Options small.
	ReadySeconds uint16
}

// StoreOptions adds a segment store to a relay (see StartWithStore): the load and chaos tests of the dynamic segments.
type StoreOptions struct {
	// Logger receives the logs of the relay; nil discards them.
	Logger *slog.Logger
	// Connections is more entries of the connections section of the bootstrap file, written as YAML flow lines
	// indented by two spaces.
	Connections string
	// Sections is more top-level sections of the bootstrap file (for example the segments resolver).
	Sections string
	// LookupEnv resolves the fromEnv secrets of Connections (nil: none).
	LookupEnv func(string) (string, bool)
	// SegmentsDoc is a Segments document that the flag set lists in its segmentSources. Empty: none.
	SegmentsDoc string
}

// Relay is a running relay proxy: a version 2 core on a file store, and its HTTP server when it listens.
type Relay struct {
	// newManager builds the manager of each exporter; nil is the default manager.
	newManager events.NewManagerFunc
	sink       *httptest.Server
	server     *api.Server
	core       *relaycore.Core
	streams    *corehttp.Streams
	cancel     context.CancelFunc
	// FlagSets finds the flag set of APIKey, to build handlers in-process.
	FlagSets service.FlagSetResolver
	// Metrics are the metrics of the handlers.
	Metrics *metric.Metrics
	// BaseURL is the loopback URL of the HTTP server (only if Options.Listen): the client APIs.
	BaseURL string
	// OpsURL is the loopback URL of its ops listener (only if Options.Listen): health, probes, info, metrics, admin.
	OpsURL string
	store  *StoreOptions
	// log is the logger of StartDocumentWithLogger.
	log *slog.Logger
	// lookupEnv resolves the secrets of a bootstrap file that the caller wrote (StartDocument).
	lookupEnv func(string) (string, bool)
	dir       string
	loops     sync.WaitGroup
	// generation is the number of the flag file versions written.
	generation atomic.Uint64
	// SinkRequests counts the requests received by the webhook sink.
	SinkRequests atomic.Int64
	// SinkBytes counts the bytes received by the webhook sink.
	SinkBytes atomic.Int64
}

// Start starts a relay proxy.
func Start(opts Options) (*Relay, error) { return StartWithStore(&opts, nil) }

// StartWithStore starts a relay proxy with the segment store that store describes (nil: none, as Start).
func StartWithStore(opts *Options, store *StoreOptions) (_ *Relay, err error) {
	dir, err := os.MkdirTemp(opts.TempDir, "ffrelay")
	if err != nil {
		return nil, fmt.Errorf("create relay temp dir: %w", err)
	}

	r := &Relay{dir: dir, store: store}

	defer func() {
		if err != nil {
			r.Close() // releases whatever was started and removes the temp dir
		}
	}()

	err = r.publish(opts.FlagsYAML)
	if err != nil {
		return nil, err
	}

	cfg, err := r.bootstrapConfig(opts)
	if err != nil {
		return nil, err
	}

	err = r.launch(cfg, opts, r.checkServed)
	if err != nil {
		return nil, err
	}

	return r, nil
}

// StartDocument starts a relay proxy on a version 2 bootstrap file that the caller wrote, and on content that the
// caller published to the store that the file names before the call (generation 1 at least). The relay owns no
// directory and no sink. lookupEnv resolves the secrets of the file (nil: none). A failed start releases what it
// started.
func StartDocument(doc string, lookupEnv func(string) (string, bool), opts *Options) (*Relay, error) {
	return StartDocumentWithLogger(doc, lookupEnv, opts, nil)
}

// StartDocumentWithLogger is StartDocument with a logger that receives the logs of the relay and the lines of its
// log exporter (nil: they are discarded).
func StartDocumentWithLogger(
	doc string, lookupEnv func(string) (string, bool), opts *Options, logger *slog.Logger,
) (*Relay, error) {
	return StartDocumentWithManager(doc, lookupEnv, opts, logger, nil)
}

// StartDocumentWithManager is StartDocumentWithLogger with the function that builds the manager of each exporter (nil:
// the default manager). A test sets the clock and the limits of the managers with it.
func StartDocumentWithManager(
	doc string, lookupEnv func(string) (string, bool), opts *Options, logger *slog.Logger,
	newManager events.NewManagerFunc,
) (_ *Relay, err error) {
	if lookupEnv == nil {
		lookupEnv = func(string) (string, bool) { return "", false }
	}

	r := &Relay{lookupEnv: lookupEnv, log: logger, newManager: newManager}

	defer func() {
		if err != nil {
			r.Close()
		}
	}()

	cfg, err := bootstrap.Parse([]byte(doc), nil, r.secrets())
	if err != nil {
		return nil, fmt.Errorf("parse the relay bootstrap file: %w", err)
	}

	err = r.launch(cfg, opts, nil)
	if err != nil {
		return nil, err
	}

	return r, nil
}

// Republish writes flagsYAML as the next version of the flag file, polls the flag set files now (what the admin refresh
// does) and returns once the engine decided it. It fails when the engine did not apply the generation.
func (r *Relay) Republish(ctx context.Context, flagsYAML string) error {
	err := r.publish(flagsYAML)
	if err != nil {
		return err
	}

	_, err = r.Refresh(ctx)

	return err
}

// Refresh polls the flag sources now (what the admin refresh does) and returns the generation that the relay serves
// once the engine decided what the poll found. It fails when the engine did not apply the generation.
func (r *Relay) Refresh(ctx context.Context) (uint64, error) {
	res, err := r.core.Refresh(ctx)
	if err != nil {
		return 0, fmt.Errorf("refresh the relay proxy: %w", err)
	}

	if res.Engine.Outcome != flagruntime.OutcomeApplied {
		return 0, fmt.Errorf("%w: %s %s", errNotApplied, res.Engine.Outcome, res.Engine.Detail)
	}

	return res.Running, nil
}

// Status is the status of the core of the relay: its exporters, their counters and the event queue. It can be read
// after Close.
func (r *Relay) Status() relaycore.Status { return r.core.Status() }

// OpenStreams is the number of change streams (SSE) that clients have open on the relay.
func (r *Relay) OpenStreams() int { return r.streams.Connected().SSE }

// Dir returns the temporary directory holding the flag file (removed by Close).
func (r *Relay) Dir() string { return r.dir }

// Close stops the relay proxy and removes its temporary flag file.
func (r *Relay) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), readyTimeout)
	defer cancel()

	if r.streams != nil {
		_ = r.streams.Close(ctx)
	}

	if r.server != nil {
		r.server.Stop(ctx)
	}

	if r.core != nil {
		err := r.core.Shutdown(ctx)
		if err != nil {
			nilguard.LoggerOrDiscard(r.logger()).LogAttrs(ctx, slog.LevelWarn,
				"the relay core did not shut down cleanly", slogkit.Err(err))
		}
	}

	if r.cancel != nil {
		r.cancel()
	}

	r.loops.Wait()

	if r.sink != nil {
		r.sink.CloseClientConnections()
		r.sink.Close()
	}

	if r.dir != "" {
		_ = os.RemoveAll(r.dir)
	}
}

// launch starts the core of the relay on cfg, waits for its first generation and, with Listen, serves HTTP. check, when
// not nil, runs once the first generation is applied.
func (r *Relay) launch(cfg *bootstrap.Config, opts *Options, check func(context.Context) error) error {
	var err error

	r.Metrics, err = metric.NewMetrics()
	if err != nil {
		return fmt.Errorf("init relay metrics: %w", err)
	}

	r.streams = corehttp.NewStreams(context.Background())

	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel

	rounds := make(chan flagruntime.RoundResult, roundsBuffer)

	host, _ := os.Hostname()

	core, err := relaycore.New(ctx, cfg, &relaycore.Deps{
		Hostname:   host,
		Logger:     r.logger(),
		Registerer: r.Metrics.Registry,
		NewManager: r.newManager,
		Broadcast:  r.streams.Broadcast,
		Secrets:    r.secrets(),
		Hooks: flagruntime.Hooks{AfterRound: func(res flagruntime.RoundResult) {
			select {
			case rounds <- res:
			default:
			}
		}},
	})
	if err != nil {
		return fmt.Errorf("init relay core: %w", err)
	}

	r.core = core
	r.FlagSets = corehttp.NewAdapter(core)

	r.loops.Go(func() { _ = core.Run(ctx) })

	limit := readyTimeout
	if opts.ReadySeconds > 0 {
		limit = time.Duration(opts.ReadySeconds) * time.Second
	}

	err = waitApplied(rounds, limit)
	if err != nil {
		return err
	}

	if check != nil {
		err = check(ctx)
		if err != nil {
			return err
		}
	}

	ready := corehttp.NewReadiness(core)

	if opts.Listen {
		err = r.listen(ready, *opts)
		if err != nil {
			return err
		}
	}

	return nil
}

// listen serves the HTTP API on a free loopback port.
func (r *Relay) listen(ready *corehttp.Readiness, opts Options) error {
	listener, port, err := listenLoopback()
	if err != nil {
		return err
	}

	opsListener, opsPort, err := listenLoopback()
	if err != nil {
		_ = listener.Close()

		return err
	}

	opsHost := "127.0.0.1"
	settings := api.Settings{
		Mode: api.ServerModeHTTP, Host: "127.0.0.1", Port: port, EnableH2C: opts.H2C,
		MonitoringHost: &opsHost, MonitoringPort: opsPort,
		// the relay of the load tests serves every client endpoint, the flag configuration among them
		InProcessEvaluation:      true,
		Version:                  "",
		UnixSocketMode:           nil,
		UnixSocketPath:           "",
		WebsocketAllowedOrigins:  nil,
		TLS:                      nil,
		MonitoringTLS:            nil,
		OfrepEventStream:         ofrep.EventStream{},
		Telemetry:                opentelemetry.Settings{},
		ValidateFlags:            semaphore.ValidateFlagsLimits{},
		EvaluationMaxBodyBytes:   0,
		CollectorMaxBodyBytes:    0,
		ConfigSyncMinInterval:    0,
		CollectorMaxEvents:       0,
		AllowContextDateTime:     false,
		DisableSSE:               false,
		DisableWebsocket:         false,
		WebsocketPingInterval:    0,
		Debug:                    false,
		Swagger:                  false,
		Pprof:                    false,
		ExposeLegacyMetrics:      false,
		DisableVersionHeader:     false,
		DisableSemaphoreMetadata: false,
	}

	server, err := corehttp.New(r.core, &corehttp.Config{
		Settings: &settings, Streams: r.streams, Metrics: r.Metrics, Readiness: ready,
		Usage: r.core.Usage(),
	}, api.WithListener(listener), api.WithMonitoringListener(opsListener))
	if err != nil {
		_ = listener.Close()
		_ = opsListener.Close()

		return fmt.Errorf("init relay server: %w", err)
	}

	r.server = &server
	r.loops.Go(func() { server.StartWithContext(context.Background()) })
	r.BaseURL = fmt.Sprintf("http://127.0.0.1:%d", port)
	r.OpsURL = fmt.Sprintf("http://127.0.0.1:%d", opsPort)

	// the health endpoint is served by the ops listener
	return waitHealthy(r.OpsURL)
}

// listenLoopback binds a free loopback port. The listener stays bound until the server serves on it: closing it
// to reuse its port would let another test (or an outgoing connection) take the port before the server binds it.
func listenLoopback() (net.Listener, int, error) {
	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, 0, fmt.Errorf("listen on loopback: %w", err)
	}

	tcpAddr, ok := listener.Addr().(*net.TCPAddr)
	if !ok {
		_ = listener.Close()

		return nil, 0, fmt.Errorf("%w: %T", errUnexpectedListenerAddr, listener.Addr())
	}

	return listener, tcpAddr.Port, nil
}

// publish writes the objects and the document of the flag set to the file store of the relay.
func (r *Relay) publish(flagsYAML string) error {
	// the engine serves a flag set whose flags it rejected, as an empty one: refuse a file that is not YAML here
	var flags map[string]any

	err := yaml.Unmarshal([]byte(flagsYAML), &flags)
	if err != nil {
		return fmt.Errorf("the flag file of the relay is not YAML: %w", err)
	}

	store := filepath.Join(r.dir, storeDir)

	put := func(key string, data []byte) error {
		path := filepath.Join(store, key)

		dirErr := os.MkdirAll(filepath.Dir(path), 0o750)
		if dirErr != nil {
			return fmt.Errorf("create the store directory: %w", dirErr)
		}

		// written aside and renamed: a poll that runs meanwhile never reads half of an object
		tmp := path + ".tmp"

		writeErr := os.WriteFile(tmp, data, 0o600)
		if writeErr != nil {
			return fmt.Errorf("write the store object: %w", writeErr)
		}

		writeErr = os.Rename(tmp, path)
		if writeErr != nil {
			return fmt.Errorf("publish the store object: %w", writeErr)
		}

		return nil
	}

	r.generation.Add(1)

	files := map[string][]byte{flagsKey: []byte(flagsYAML)}

	setFile := "name: " + setName + "\napiKeys: [" + APIKey + "]\nflags:\n  - {key: " + flagsKey + "}\n"

	if r.store != nil && r.store.SegmentsDoc != "" {
		files[segmentsKey] = []byte(r.store.SegmentsDoc)
		setFile += "segments:\n  - {key: " + segmentsKey + "}\n"
	}

	files[setKey] = []byte(setFile)

	// the flag set file goes last: a poll that runs meanwhile finds its files
	for _, key := range []string{flagsKey, segmentsKey, setKey} {
		data, ok := files[key]
		if !ok {
			continue
		}

		err = put(key, data)
		if err != nil {
			return err
		}
	}

	return nil
}

// logger is the logger of the relay (nil discards).
func (r *Relay) logger() *slog.Logger {
	if r.log != nil {
		return r.log
	}

	if r.store == nil {
		return nil
	}

	return r.store.Logger
}

// bootstrapConfig is the version 2 file of the relay: the file store, and the webhook exporter when the options ask
// for one.
func (r *Relay) bootstrapConfig(opts *Options) (*bootstrap.Config, error) {
	doc := "version: 2\nconnections:\n  " + connName + ": {type: file, path: " + strconv.Quote(
		filepath.Join(r.dir, storeDir),
	) + "}\n" + r.storeConnections() +
		"flagSets:\n  sources: [{connection: " + connName + ", prefix: flagsets/}]\n  jitter: 0\n"

	if r.store != nil {
		doc += r.store.Sections
	}

	if opts.ExporterMode != "" {
		r.sink = httptest.NewServer(r.sinkHandler(opts.ExporterMode))

		flush := opts.FlushIntervalMs
		if flush == 0 {
			flush = 1000
		}

		maxMem := opts.MaxEventInMemory
		if maxMem == 0 {
			maxMem = 100000
		}

		doc += fmt.Sprintf(
			"exporters:\n  sink: {kind: webhook, endpointUrl: {fromEnv: %s}, flushInterval: %q, maxEventInMemory: %d}\n",
			sinkEnv,
			time.Duration(flush)*time.Millisecond,
			maxMem,
		)
	}

	cfg, err := bootstrap.Parse([]byte(doc), nil, r.secrets())
	if err != nil {
		return nil, fmt.Errorf("parse the relay bootstrap file: %w", err)
	}

	return cfg, nil
}

func (r *Relay) storeConnections() string {
	if r.store == nil {
		return ""
	}

	return r.store.Connections
}

// checkServed evaluates a flag of the flag set: a corrupted object degrades its flag set only (the generation is
// applied without it), and a set that is routed but pending serves no flag.
func (r *Relay) checkServed(ctx context.Context) error {
	flagSet, err := r.FlagSets.FlagSet(APIKey)
	if err != nil {
		return fmt.Errorf("%w: the flag set is not served: %w", errNotReady, err)
	}

	key := loadtest.FlagKey(loadtest.Scenarios()[0], loadtest.Types()[0], false)

	_, err = flagSet.RawVariation(ctx, key, ffcontext.NewEvaluationContext("readiness"), nil)
	if err != nil {
		return fmt.Errorf("%w: the flag %s is not served: %w", errNotReady, key, err)
	}

	return nil
}

// secrets reads the address of the sink from a variable that only the relay sees, not from the process environment.
func (r *Relay) secrets() bootstrap.LoadOptions {
	if r.lookupEnv != nil {
		return bootstrap.LoadOptions{
			LookupEnv:          r.lookupEnv,
			ReadFile:           nil,
			AllowInlineSecrets: false,
			SkipRelayChecks:    false,
		}
	}

	return bootstrap.LoadOptions{
		LookupEnv: func(name string) (string, bool) {
			if name == sinkEnv && r.sink != nil {
				return r.sink.URL, true
			}

			if r.store != nil && r.store.LookupEnv != nil {
				return r.store.LookupEnv(name)
			}

			return "", false
		},
		ReadFile:           nil,
		AllowInlineSecrets: false,
		SkipRelayChecks:    false,
	}
}

// waitApplied waits for the engine to decide the first document, whatever its generation, and fails when it rejects
// it (a flag file that is not valid). A round without content (the bootstrap round) is skipped.
func waitApplied(rounds <-chan flagruntime.RoundResult, limit time.Duration) error {
	timeout := time.After(limit)

	for {
		select {
		case res := <-rounds:
			switch {
			case res.Revision == 0:
				// no content: the bootstrap round, before the first document
			case res.Outcome == flagruntime.OutcomeApplied && res.ContentApplied:
				return nil
			case res.Outcome == flagruntime.OutcomeRejected:
				return fmt.Errorf("%w: the engine rejected the flags", errNotReady)
			}
		case <-timeout:
			return fmt.Errorf("%w: no generation was applied in %s", errNotReady, limit)
		}
	}
}

func (r *Relay) sinkHandler(mode loadtest.ExporterMode) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		n, _ := io.Copy(io.Discard, req.Body)

		r.SinkRequests.Add(1)
		r.SinkBytes.Add(n)

		switch mode {
		case loadtest.ExporterFailing:
			w.WriteHeader(http.StatusInternalServerError)
		case loadtest.ExporterSlow:
			select {
			case <-time.After(loadtest.SlowDelay):
			case <-req.Context().Done():
				return
			}

			w.WriteHeader(http.StatusOK)
		case loadtest.ExporterDiscard:
			w.WriteHeader(http.StatusOK)
		}
	}
}

// healthRequestTimeout bounds one health request.
const healthRequestTimeout = 5 * time.Second

// waitHealthy polls the relay proxy health endpoint until it answers or 15s elapse.
func waitHealthy(baseURL string) error {
	client := &http.Client{Timeout: healthRequestTimeout}
	deadline := time.Now().Add(readyTimeout)

	for {
		var resp *http.Response

		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, baseURL+"/health", http.NoBody)
		if err == nil {
			resp, err = client.Do(req)
		}

		if err == nil {
			_ = resp.Body.Close()

			return nil
		}

		if time.Now().After(deadline) {
			return fmt.Errorf("relay proxy did not start: %w", err)
		}

		time.Sleep(readyPollInterval)
	}
}
