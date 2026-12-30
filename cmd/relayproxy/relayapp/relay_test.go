package relayapp_test

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"runtime/pprof"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relayapp"
	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/statedir"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	// waitBound bounds every wait of the tests: it is a failure bound, never a pause.
	waitBound     = 30 * time.Second
	connName      = "control"
	flagsObject   = "flags-a"
	tenantSet     = "tenant"
	tenantKey     = "11111111-1111-4111-8111-111111111111"
	adminKey      = "22222222-2222-4222-8222-222222222222"
	otherAdminKey = "44444444-4444-4444-8444-444444444444"
	flagKey       = "f"
	evalPath      = "/ofrep/v1/evaluate/flags/" + flagKey
	readyPath     = "/readyz"
	reasonDown    = "shutting-down"
	rigLabel      = "relayrig"
)

// The link flags of the version tests.
const (
	linkedVersion = "v9.8.7"
	linkedCommit  = "0123abc"
	linkedDate    = "2026-01-02T03:04:05Z"
)

// errPortInUse is the failure of the address that is already bound.
var errPortInUse = errors.New("address already in use")

var errLoad = errors.New("load failed")

// tickScheduler is the scheduler of the reader that the test drives: a round per tick, no timer.
//
// The change source runs a loop for each source; the scheduler is a barrier for them: it reports one round when every
// loop
// has ended its own, and one tick lets every loop go on.
type tickScheduler struct {
	entered chan struct{}
	release chan struct{}
	// onStop runs when the polling loop is told to stop, that is during the stop of the core.
	onStop func()
	gate   chan struct{}
	// waiting are the loops that wait now, each named by its wake channel (one for each loop): a loop that comes back
	// before the others cannot count twice.
	waiting map[<-chan struct{}]struct{}
	// lanes is the number of loops that wait together; zero is one.
	lanes int
	mu    sync.Mutex
}

// syncBuffer is a log sink that the test can read while the relay writes to it.
type syncBuffer struct {
	wrote chan struct{}
	buf   bytes.Buffer
	mu    sync.Mutex
}

// store is a directory that a publisher fills: the objects by content, and the manifest last.
type store struct {
	t *testing.T
	// remote, when set, is a bucket or a container that holds the objects instead of the directory.
	remote *remoteStore
	dir    string
	gen    uint64
}

// remoteStore is the object store of a test that runs the relay on a cloud source: the connection as the bootstrap file
// has it, and how the test writes and removes an object.
type remoteStore struct {
	put    func(key string, data []byte)
	remove func(key string)
	// connection is the body of the connection named connName, each line indented by four spaces.
	connection string
	// sources are the entries of flagSets.sources, each line indented by four spaces; empty is the prefix flagsets/ of
	// the connection (a connection that cannot list names its flag set files).
	sources string
	// keepsMissing tells that the sources name their flag set files by key: a file that disappears keeps its flags.
	keepsMissing bool
	// lanes is the number of sources, each of which the change source loops over on its own; zero is one.
	lanes int
}

type relayRig struct {
	signalErr  func() error // the Err of the context the relay runs with, read by the drain hook
	drainErr   error
	hardStop   chan context.CancelFunc
	store      *store
	client     *http.Client
	rounds     chan flagruntime.RoundResult
	reload     chan struct{}
	done       chan int
	finished   chan struct{}
	sched      *tickScheduler
	draining   chan struct{}
	timeoutEnd chan context.CancelFunc
	cancel     context.CancelFunc
	stdout     *bytes.Buffer
	stderr     *syncBuffer
	timeoutFor chan time.Duration
	// windowFor and windowEnd are the window of the exporter drain when the rig takes it over (exporterWindow).
	windowFor chan time.Duration
	windowEnd chan context.CancelFunc
	label     string
	url       string
	// opsURL is the base URL of the ops listener: probes, info, metrics and the admin API.
	opsURL    string
	cfgPath   string
	drainBody string
	plain     string
	// baseGen is the number of generations of the store that this relay did not see: it started after them.
	baseGen uint64
	// extraGen is the number of generations that the first pull took beyond the one that the tests count.
	extraGen    uint64
	drainStatus int
	snapshot    uint64
	storeDown   bool
	// pulled tells that awaitFirstPull ran.
	pulled bool
}

type rigOptions struct {
	stateFS      statedir.FS
	boundAddress chan string
	reads        chan string
	drainWait    func(ctx context.Context, delay time.Duration) error
	onDraining   func(ctx context.Context)
	// onTimeout runs when the shutdown starts the timeout of the stop: the drain is over, the servers still serve.
	onTimeout func()
	// remote runs the relay on a cloud store instead of the directory.
	remote *remoteStore
	// shareStore makes the relay read the store of another relay of the test (a replica, or the restart of one): the
	// store is not filled again.
	shareStore *store
	// direct fills the store with flag set files and flag files before the relay starts.
	direct func(s *store)
	// serverOptions are added to the options of the API server, listenFails makes it fail to bind its address.
	// broadcast sees every change the core hands to the streams.
	broadcast func(flagruntime.Change)
	// readFile replaces the reading of the bootstrap file (a gate of the test).
	readFile func(string) ([]byte, error)
	// onCoreStop runs in the polling loop when the core is stopping.
	onCoreStop func()
	// lookupEnv is the environment of the relay, empty when nil.
	lookupEnv func(string) (string, bool)
	// plain is the `flags` section of the bootstrap file: the relay then has no flagSets sources, and the store holds
	// the flag files only.
	plain         string
	extra         string
	flags         []string
	serverOptions []api.Option
	// storeDown points the file connection at a directory that is not there: every listing fails, as for a store
	// that is down.
	storeDown   bool
	listenFails bool
	// inProcess turns server.inProcessEvaluation on (POST /v1/flag/configuration).
	inProcess bool
	// stagesOutliveStop keeps the timeouts of the stop alive when the shutdown context ends, so that every step of a
	// hard stop succeeds: a relay with nothing left to cut.
	stagesOutliveStop bool
	// noOps starts the relay without an ops listener (the rig opens one otherwise).
	noOps      bool
	watchDrain bool
	// exporterWindow makes the window of the exporter drain a context that the test ends (rig.windowEnd).
	exporterWindow bool
	// streamsOff leaves the change streams as the file has them: off unless the extra part turns them on.
	streamsOff bool
}

// heldFS is a cache directory file system whose first rename waits for the test: a write that the disk does not finish.
type heldFS struct {
	statedir.FS

	entered chan struct{}
	release chan struct{}
	// closed is closed when the root is closed: the core does it last, after the writer ended.
	closed    chan struct{}
	once      sync.Once
	closeOnce sync.Once
}

type heldRoot struct {
	statedir.Root

	held *heldFS
}

// streamCounts are the series of the streams that a scrape read.
type streamCounts struct{ open, registered corehttp.ClientCounts }

func (s *tickScheduler) Wait(ctx context.Context, _ time.Duration, wake <-chan struct{}) error {
	s.mu.Lock()

	if s.gate == nil {
		s.gate = make(chan struct{})
	}

	if s.waiting == nil {
		s.waiting = map[<-chan struct{}]struct{}{}
	}

	gate := s.gate
	s.waiting[wake] = struct{}{}
	last := len(s.waiting) >= max(s.lanes, 1)
	s.mu.Unlock()

	if last {
		s.entered <- struct{}{}
	}

	select {
	case <-ctx.Done():
		if s.onStop != nil {
			s.onStop()
		}

		return fmt.Errorf("tick scheduler: %w", ctx.Err())
	case <-s.release:
		// the loop that receives the tick lets the others go
		s.mu.Lock()
		current := s.gate == gate

		if current {
			clear(s.waiting)
			s.gate = nil
		}

		s.mu.Unlock()

		if !current {
			// a loop that was let go already and is late: the tick belongs to the loops of the round that waits now
			select {
			case s.release <- struct{}{}:
			case <-ctx.Done():
			}

			return nil
		}

		close(gate)

		return nil
	case <-gate:
		return nil
	case <-wake:
		s.mu.Lock()
		delete(s.waiting, wake)
		s.mu.Unlock()

		return nil
	}
}

func (b *syncBuffer) Write(data []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.wrote != nil {
		close(b.wrote)
		b.wrote = nil
	}

	got, err := b.buf.Write(data)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

// awaitContains waits until the log holds text and reports whether it did within waitBound. It wakes on each write.
func (b *syncBuffer) awaitContains(text string) bool {
	deadline := time.After(waitBound)

	for {
		b.mu.Lock()

		if strings.Contains(b.buf.String(), text) {
			b.mu.Unlock()

			return true
		}

		if b.wrote == nil {
			b.wrote = make(chan struct{})
		}

		wrote := b.wrote
		b.mu.Unlock()

		select {
		case <-wrote:
		case <-deadline:
			return false
		}
	}
}

// laneCount is the number of loops of the change source of the store.
func (r *remoteStore) laneCount() int {
	if r == nil {
		return 1
	}

	return max(r.lanes, 1)
}

func (s *store) put(key string, data []byte) {
	s.t.Helper()

	if s.remote != nil {
		s.remote.put(key, data)

		return
	}

	path := filepath.Join(s.dir, key)
	require.NoError(s.t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(s.t, os.WriteFile(path, data, 0o600))
}

// remove deletes one object.
func (s *store) remove(key string) {
	s.t.Helper()

	if s.remote != nil {
		s.remote.remove(key)

		return
	}

	require.NoError(s.t, os.Remove(filepath.Join(s.dir, key)))
}

// publish writes the flag set of tenantKey over one flags object that holds the flag f valued value.
func (s *store) publish(value int) {
	s.t.Helper()

	s.publishDocs([]flagspec.FlagSet{
		{Name: tenantSet, Sources: []string{flagsObject}, APIKeys: []string{tenantKey}},
	}, map[string]string{flagsObject: flagYAML(value)})
}

// flagYAML is a flags document of the flag f valued value.
func flagYAML(value int) string { return flagYAMLOf(flagKey, value) }

// flagYAMLOf is a flags document of the flag key valued value.
func flagYAMLOf(key string, value int) string {
	return fmt.Sprintf("%s:\n  variations:\n    v: %d\n  defaultRule:\n    variation: v\n", key, value)
}

// publishDocs writes the flag set files and the flag files (by name) over what the store held: a flag set or flag
// file that is not in the call is removed. The relay finds the change on its next pass.
func (s *store) publishDocs(sets []flagspec.FlagSet, flags map[string]string) {
	s.t.Helper()

	s.gen++

	for _, dir := range []string{"flagsets", "flags"} {
		require.NoError(s.t, os.RemoveAll(filepath.Join(s.dir, dir)))
	}

	for _, name := range slices.Sorted(maps.Keys(flags)) {
		s.put("flags/"+name+".yaml", []byte(flags[name]))
	}

	for i := range sets {
		set := &sets[i]

		var doc strings.Builder

		_, _ = doc.WriteString("name: " + set.Name + "\n")

		if len(set.APIKeys) > 0 {
			_, _ = doc.WriteString("apiKeys: [" + strings.Join(set.APIKeys, ", ") + "]\n")
		} else {
			_, _ = doc.WriteString("public: true\n")
		}

		_, _ = doc.WriteString("flags:\n")

		for _, source := range set.Sources {
			_, _ = doc.WriteString("  - {key: flags/" + source + ".yaml}\n")
		}

		s.put("flagsets/"+set.Name+".yaml", []byte(doc.String()))
	}
}

// bootstrapDoc is a bootstrap file on the file store of dir: the relay finds the flag set files below flagsets/.
func bootstrapDoc(dir, extra string) string {
	return "version: 2\nconnections:\n  " + connName + ": {type: file, path: " + dir + "}\n" +
		"flagSets:\n  sources:\n    - {connection: " + connName + ", prefix: flagsets/}\n  jitter: 0\n" + extra
}

func startRelay(t *testing.T, ropts *rigOptions) *relayRig {
	t.Helper()

	dir := t.TempDir()

	rig := &relayRig{
		store:  &store{t: t, dir: dir},
		client: testclient.New(t),
		sched: &tickScheduler{
			entered: make(chan struct{}, 64), release: make(chan struct{}), onStop: ropts.onCoreStop,
			lanes: ropts.remote.laneCount(),
		},
		rounds:   make(chan flagruntime.RoundResult, 256),
		reload:   make(chan struct{}, 1),
		done:     make(chan int, 1),
		finished: make(chan struct{}),
		stderr:   &syncBuffer{},
		stdout:   &bytes.Buffer{},
		cfgPath:  filepath.Join(t.TempDir(), "bootstrap.yaml"),
		draining: make(chan struct{}),
		// the shutdown timeout never ends by itself: the test ends it through the cancel function it receives
		timeoutEnd: make(chan context.CancelFunc, 2), timeoutFor: make(chan time.Duration, 2),
		hardStop: make(chan context.CancelFunc, 1), label: t.Name(),
		windowFor: make(chan time.Duration, 1), windowEnd: make(chan context.CancelFunc, 1),
	}

	rig.store.remote = ropts.remote

	switch {
	case ropts.shareStore != nil:
		rig.store = ropts.shareStore
		rig.baseGen = ropts.shareStore.gen - 1
	case ropts.direct != nil:
		rig.store.gen = 1
		ropts.direct(rig.store)
	default:
		rig.store.publish(1)
	}

	rig.storeDown = ropts.storeDown
	rig.plain = ropts.plain

	extra := ropts.extra
	if ropts.inProcess {
		extra = withInProcessEvaluation(extra)
	}

	if !ropts.streamsOff {
		extra = withStreams(extra)
	}

	rig.writeConfig(extra)

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = listener.Close() }) // the relay closes it when it serves; a failed bind never does

	rig.url = "http://" + listener.Addr().String()

	served := listener
	if ropts.reads != nil {
		served = &readSignalListener{Listener: listener, reads: ropts.reads}
	}

	serverOpts := make([]api.Option, 0, 1+len(ropts.serverOptions))
	serverOpts = append(serverOpts, api.WithListener(served))

	if ropts.boundAddress != nil {
		serverOpts = []api.Option{api.WithListenFunc(func(_ context.Context, _, address string) (net.Listener, error) {
			ropts.boundAddress <- address

			return listener, nil
		})}
	}

	ctx, cancel := context.WithCancel(t.Context())
	rig.cancel = cancel
	rig.signalErr = ctx.Err

	if ropts.listenFails {
		serverOpts = []api.Option{api.WithListenFunc(func(context.Context, string, string) (net.Listener, error) {
			return nil, errPortInUse
		})}
	}

	// the probes, the info, the metrics and the admin API are served by the ops listener: the relay gets one, open
	// from the start, unless the test defines its own
	opsFlags := rig.addOpsListener(t, ropts, &serverOpts)

	serverOpts = append(serverOpts, ropts.serverOptions...)

	args := append([]string{configFlag, rig.cfgPath}, ropts.flags...)
	args = append(args, opsFlags...)

	seams := relayapp.Options{
		Load:   bootstrap.LoadOptions{ReadFile: readFileOf(ropts), LookupEnv: ropts.lookupEnv},
		Reload: rig.reload,
		Deps: relaycore.Deps{
			Broadcast: ropts.broadcast,
			Scheduler: rig.sched,
			StateFS:   ropts.stateFS,
			Hooks:     flagruntime.Hooks{AfterRound: func(res flagruntime.RoundResult) { rig.rounds <- res }},
		},
		ServerOptions: serverOpts,
		ShutdownContext: func(parent context.Context) (context.Context, context.CancelFunc) {
			shutdown, cancelShutdown := context.WithCancel(context.WithoutCancel(parent))
			rig.hardStop <- cancelShutdown

			return shutdown, cancelShutdown
		},
		DrainWait: ropts.drainWait,
		WithTimeout: func(parent context.Context, bound time.Duration) (context.Context, context.CancelFunc) {
			if ropts.stagesOutliveStop {
				parent = context.WithoutCancel(parent)
			}

			bounded, endTimeout := context.WithCancel(parent)

			if ropts.onTimeout != nil {
				ropts.onTimeout()
			}

			rig.timeoutFor <- bound

			rig.timeoutEnd <- endTimeout

			return bounded, endTimeout
		},
		OnDraining: ropts.onDraining,
	}
	if ropts.exporterWindow {
		seams.WithExporterWindow = func(parent context.Context, d time.Duration) (context.Context, context.CancelFunc) {
			bounded, endWindow := context.WithCancel(parent)

			rig.windowFor <- d

			rig.windowEnd <- endWindow

			return bounded, endWindow
		}
	}

	if ropts.watchDrain {
		seams.OnDraining = rig.onDraining
	}

	// what Main sets stays, the seams of the rig replace the rest
	change := func(opts *relayapp.Options) {
		seams.Args, seams.Stdout, seams.Stderr, seams.Build = opts.Args, opts.Stdout, opts.Stderr, opts.Build
		*opts = seams
	}

	go func() {
		defer close(rig.finished)

		// every goroutine of the relay inherits this label: a test lists what is left of it
		pprof.Do(ctx, pprof.Labels(rigLabel, rig.label), func(ctx context.Context) {
			rig.done <- relayapp.Main(ctx, args, rig.stdout, rig.stderr, noEnv, relayapp.Build{}, change)
		})
	}()

	t.Cleanup(func() {
		cancel()
		<-rig.finished
	})

	return rig
}

// addOpsListener opens the ops listener of the relay and returns the flag that puts it in the configuration. A test
// that defines an ops listener itself (in its file, or with the flag) gets none.
func (r *relayRig) addOpsListener(t *testing.T, ropts *rigOptions, serverOpts *[]api.Option) []string {
	t.Helper()

	own := strings.Contains(ropts.extra, "role: ops") ||
		slices.ContainsFunc(ropts.flags, func(flag string) bool { return strings.HasPrefix(flag, "--ops-listen") })
	if own || ropts.noOps {
		return nil
	}

	opsListener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = opsListener.Close() }) // the relay closes it when it serves; a failed bind never does

	r.opsURL = "http://" + opsListener.Addr().String()
	*serverOpts = append(*serverOpts, api.WithMonitoringListener(opsListener))

	return []string{"--ops-listen=" + opsListener.Addr().String()}
}

// onDraining records what /readyz answers while the listener is still open.
func (r *relayRig) onDraining(ctx context.Context) {
	defer close(r.draining)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.opsURL+readyPath, http.NoBody)
	if err != nil {
		r.drainErr = err

		return
	}

	resp, err := r.client.Do(req)
	if err != nil {
		r.drainErr = err

		return
	}

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	r.drainStatus, r.drainBody, r.drainErr = resp.StatusCode, string(body), err
}

func (r *relayRig) writeConfig(extra string) {
	r.store.t.Helper()

	dir := r.store.dir
	if r.storeDown {
		dir = filepath.Join(dir, "gone")
	}

	doc := bootstrapDoc(dir, extra)

	if r.store.remote != nil {
		sources := cmp.Or(r.store.remote.sources, "    - {connection: "+connName+", prefix: flagsets/}\n")
		doc = "version: 2\nconnections:\n  " + connName + ":\n" + r.store.remote.connection +
			"flagSets:\n  sources:\n" + sources + "  jitter: 0\n" + extra
	}

	if r.plain != "" {
		doc = "version: 2\nconnections:\n  " + connName + ": {type: file, path: " + dir + "}\nflagSets:\n  jitter: 0\n" +
			r.plain + extra

		if r.store.remote != nil {
			doc = "version: 2\nconnections:\n  " + connName + ":\n" + r.store.remote.connection +
				"flagSets:\n  jitter: 0\n" + r.plain + extra
		}
	}

	require.NoError(r.store.t, os.WriteFile(r.cfgPath, []byte(doc), 0o600))
}

// withStreams turns both change streams on in the extra part of the bootstrap file, unless it has a streams block.
func withStreams(extra string) string {
	const line = "  streams: {sse: {enabled: true}, websocket: {enabled: true}}\n"

	switch {
	case strings.Contains(extra, "streams:"):
		return extra
	case strings.Contains(extra, "server:\n"):
		return strings.Replace(extra, "server:\n", "server:\n"+line, 1)
	default:
		return "server:\n" + line + extra
	}
}

// withInProcessEvaluation adds server.inProcessEvaluation to the extra part of the bootstrap file.
func withInProcessEvaluation(extra string) string {
	const line = "  inProcessEvaluation: true\n"

	if strings.Contains(extra, "server:\n") {
		return strings.Replace(extra, "server:\n", "server:\n"+line, 1)
	}

	return "server:\n" + line + extra
}

// awaitRound waits for the first applied round that satisfies ok.
func (r *relayRig) awaitRound(ok func(flagruntime.RoundResult) bool) {
	r.store.t.Helper()

	timeout := time.After(waitBound)

	for {
		select {
		case res := <-r.rounds:
			if res.Outcome == flagruntime.OutcomeApplied && ok(res) {
				r.snapshot = res.Snapshot

				return
			}
		case <-timeout:
			require.FailNow(r.store.t, "the engine did not apply the expected round", r.stderr.String())
		}
	}
}

// awaitGeneration waits for the engine to apply the generation. The first one waits for the first pull of every source:
// the sources are independent, so a first pull that a test counts as one generation may have taken more, and the
// generations after it are counted from the one that it ended with.
func (r *relayRig) awaitGeneration(gen uint64) {
	r.store.t.Helper()

	if gen-r.baseGen == 1 && !r.pulled && r.opsURL != "" {
		r.awaitFirstPull()
	}

	// the generation is the count of changes this relay saw: a relay that joins a store later has fewer
	r.awaitRound(func(res flagruntime.RoundResult) bool { return res.Generation == gen-r.baseGen+r.extraGen })
}

// awaitFirstPull waits until /readyz says that every source reported once, reads the generation that is served then,
// and remembers how many generations the first pull took beyond the one that a test counts.
func (r *relayRig) awaitFirstPull() {
	t := r.store.t
	t.Helper()

	require.Eventually(
		t,
		func() bool { return ready(t, strings.TrimPrefix(r.opsURL, "http://")) },
		waitBound,
		time.Millisecond,
		r.stderr.String(),
	)

	status, body := get(t, r.opsURL+"/info", nil)
	require.Equal(t, http.StatusOK, status)

	var info model.InfoResponse

	require.NoError(t, json.Unmarshal([]byte(body), &info, jsonkit.Lenient()))
	require.NotNil(t, info.Config)

	r.pulled, r.extraGen = true, info.Config.Generation-1
}

// poll lets the reader poll once and waits for the generation that was last published to be live.
func (r *relayRig) poll() {
	r.store.t.Helper()

	select {
	case <-r.sched.entered:
	case <-time.After(waitBound):
		require.FailNow(r.store.t, "the reader did not end its round")
	}

	select {
	case r.sched.release <- struct{}{}:
	case <-time.After(waitBound):
		require.FailNow(r.store.t, "the reader is not waiting for a tick")
	}

	select {
	case <-r.sched.entered:
	case <-time.After(waitBound):
		require.FailNow(r.store.t, "the reader did not end its next round")
	}

	r.awaitGeneration(r.store.gen)
}

func get(t *testing.T, url string, headers http.Header) (int, string) {
	t.Helper()

	return doRequest(t, http.MethodGet, url, "", headers)
}

func doRequest(t *testing.T, method, url, body string, headers http.Header) (int, string) {
	t.Helper()

	req, err := http.NewRequestWithContext(t.Context(), method, url, strings.NewReader(body))
	require.NoError(t, err)

	maps.Copy(req.Header, headers)

	resp, err := testclient.New(t).Do(req)
	require.NoError(t, err)

	defer func() { require.NoError(t, resp.Body.Close()) }()

	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp.StatusCode, string(data)
}

// evaluate evaluates the flag f with the key and returns the status and the value.
func (r *relayRig) evaluate(key string) (int, any) {
	r.store.t.Helper()

	status, body := doRequest(r.store.t, http.MethodPost, r.url+evalPath, `{"context":{"targetingKey":"u"}}`,
		http.Header{"X-Api-Key": {key}, headerContentType: {mimeJSON}})

	var out struct {
		Value any `json:"value"`
	}

	//nolint:errcheck // best-effort parse; mismatch fails next assertion
	_ = json.Unmarshal([]byte(body), &out, jsonkit.Lenient())

	return status, out.Value
}

// adminKnown reports whether the ops listener knows the admin key of the tests: a client route answers an admin key
// as an unknown key (401), so the admin API is the place to ask.
func (r *relayRig) adminKnown() bool {
	r.store.t.Helper()

	status, _ := doRequest(r.store.t, http.MethodPost, r.opsURL+"/admin/v1/flags/validate", `{}`,
		http.Header{headerAPIKey: {adminKey}, headerContentType: {mimeJSON}})

	return status != http.StatusUnauthorized
}

func TestRunServesAFileStore(t *testing.T) {
	t.Parallel()

	rig := startRelay(
		t,
		&rigOptions{extra: "auth:\n  adminKeys: [" + adminKey + "]\nevaluation:\n  environment: test\n"},
	)
	rig.awaitGeneration(1)

	status, body := get(t, rig.opsURL+readyPath, nil)
	assert.Equal(t, http.StatusOK, status)
	assert.JSONEq(t, `{"ready":true,"state":"serving"}`, body)

	status, value := rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 1, value, 0)

	status, _ = rig.evaluate("33333333-3333-4333-8333-333333333333")
	assert.Equal(t, http.StatusUnauthorized, status)

	// an object change is live after one poll, without a restart
	rig.store.publish(2)
	rig.poll()

	status, value = rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 2, value, 0)

	assert.Contains(t, rig.stdout.String(), "Semaphore Relay Proxy")
}

func TestRunReloadsTheBootstrapFile(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{})
	rig.awaitGeneration(1)

	// the admin key is unknown: 401. After the reload the admin API of the ops listener accepts it (a client route
	// answers 401 either way).
	status, _ := rig.evaluate(adminKey)
	assert.Equal(t, http.StatusUnauthorized, status)

	rig.writeConfig("auth:\n  adminKeys: [" + adminKey + "]\n")

	rig.reload <- struct{}{}

	// every applied round is a chance to see the reload: the admin API turns from refusing the key to accepting it
	timeout := time.After(waitBound)

	for !rig.adminKnown() {
		select {
		case <-rig.rounds:
		case <-timeout:
			require.FailNow(t, "the reload of the bootstrap file was not applied")
		}
	}

	assert.True(t, rig.adminKnown())
}

func TestRunShutsDownInOrder(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{watchDrain: true})
	rig.awaitGeneration(1)

	rig.cancel()

	select {
	case <-rig.draining:
	case <-time.After(waitBound):
		require.FailNow(t, "the relay did not start to drain")
	}

	// the readiness fails first, while the listener still answers
	require.NoError(t, rig.drainErr)
	assert.Equal(t, http.StatusServiceUnavailable, rig.drainStatus)
	assert.JSONEq(t, `{"ready":false,"reason":"`+reasonDown+`"}`, rig.drainBody)

	select {
	case code := <-rig.done:
		assert.Equal(t, 0, code)
	case <-time.After(waitBound):
		require.FailNow(t, "the relay did not stop")
	}

	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, rig.opsURL+readyPath, http.NoBody)
	require.NoError(t, err)

	resp, err := testclient.New(t).Do(req)
	if err == nil {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = resp.Body.Close()
	}

	require.Error(t, err, "the listener is closed after the shutdown")
}

func TestRunRefusesWhatItCanNotServe(t *testing.T) {
	t.Parallel()

	taken, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = taken.Close() })

	dir := t.TempDir()
	st := &store{t: t, dir: dir}
	st.publish(1)

	tests := []struct {
		name     string
		doc      string
		wantErr  string
		args     []string
		flags    []string
		wantCode int
	}{
		{
			name: "a version 1 file", doc: "retrievers:\n  - kind: file\n    path: flags.yaml\n", wantCode: 1,
			wantErr: "version 2 required",
		},
		{name: "version 1 declared", doc: "version: 1\n", wantCode: 1, wantErr: "version 2 required"},
		{name: "an unknown key", doc: bootstrapDoc(dir, "studio: {}\n"), wantCode: 1, wantErr: "studio"},
		{
			name:     "no flag sets",
			doc:      "version: 2\n",
			wantCode: 1,
			wantErr:  "flagSets: the bootstrap file has neither flagSets.sources nor flags.sources",
		},
		{
			name: "a unix socket and an api listener",
			doc: bootstrapDoc(dir,
				"server:\n  unixSocketPath: /tmp/semaphore.sock\n  listeners:\n    - {name: a, address: \":1\"}\n"),
			wantCode: 1,
			wantErr:  "the unix socket serves the api instead of an api listener",
		},
		{name: "two api listeners", doc: bootstrapDoc(dir, "server:\n  listeners:\n    - {name: a, address: \":1\"}\n"+
			"    - {name: b, address: \":2\"}\n"), wantCode: 1, wantErr: "the relay serves one api listener"},
		{name: "a port in use", doc: bootstrapDoc(dir, "server:\n  listeners:\n    - {name: api, address: \""+
			taken.Addr().String()+"\"}\n"), wantCode: 1, wantErr: "Error starting relay proxy"},
		{name: "no file", args: []string{}, wantCode: 1, wantErr: "no bootstrap file"},
		{name: "an admin key reference that does not resolve", doc: bootstrapDoc(dir,
			"auth:\n  adminKeys: ["+adminKey+", {fromEnv: ADMIN_MISSING}]\n"), wantCode: 1, wantErr: "auth.adminKeys"},
		{
			name:     "a flag without its value",
			args:     []string{"--listen"},
			wantCode: exitUsage,
			wantErr:  "invalid command line",
		},
		{
			name: "listen override", doc: bootstrapDoc(dir, ""), flags: []string{"--listen=nowhere"}, wantCode: 1,
			wantErr: "set by flag --listen",
		},
		{
			name:     "ops listen override",
			doc:      bootstrapDoc(dir, ""),
			flags:    []string{"--ops-listen=nowhere"},
			wantCode: 1,
			wantErr:  "set by flag --ops-listen",
		},
		{
			name: "log level override", doc: bootstrapDoc(dir, ""), flags: []string{"--log-level=loud"}, wantCode: 1,
			wantErr: "set by flag --log-level",
		},
		{
			name: "log format override", doc: bootstrapDoc(dir, ""), flags: []string{"--log-format=xml"}, wantCode: 1,
			wantErr: "set by flag --log-format",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			args := tt.args
			if args == nil {
				path := filepath.Join(t.TempDir(), "bootstrap.yaml")
				require.NoError(t, os.WriteFile(path, []byte(tt.doc), 0o600))

				args = append([]string{configFlag, path}, tt.flags...)
			}

			var stderr syncBuffer

			code := relayapp.Main(t.Context(), args, io.Discard, &stderr, noEnv, relayapp.Build{})

			assert.Equal(t, tt.wantCode, code)
			assert.Contains(t, stderr.String(), tt.wantErr)
		})
	}
}

func TestRunWithoutMetrics(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{extra: "observability:\n  metrics: {enabled: false}\n"})
	rig.awaitGeneration(1)

	status, _ := rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)

	status, _ = get(t, rig.opsURL+"/metrics", nil)
	assert.Equal(t, http.StatusNotFound, status, "no metrics are served when they are disabled")
}

// One strict parse decides what run does: --help wins over --version, a false flag is not a request, and a request
// does not excuse an unknown flag.
func TestRunHelpVersionPrecedence(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantStdout string
		wantStderr string
		args       []string
		wantCode   int
	}{
		{name: "help=false and version", args: []string{"--help=false", versionFlag},
			wantStdout: "semaphore " + linkedVersion + "\ncommit: " + linkedCommit + "\n"},
		{name: "version=false starts normally", args: []string{"--version=false"}, wantCode: 1,
			wantStderr: "configuration error"},
		{name: "help and version", args: []string{helpFlag, versionFlag}, wantStdout: "Usage: semaphore"},
		{name: "version and help", args: []string{versionFlag, helpFlag}, wantStdout: "Usage: semaphore"},
		{name: "help and version, unknown flag", args: []string{helpFlag, versionFlag, unknownFlag},
			wantCode: exitUsage, wantStderr: unknownFlagText},
		{name: "version and help, unknown flag", args: []string{versionFlag, helpFlag, unknownFlag},
			wantCode: exitUsage, wantStderr: unknownFlagText},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var stdout, stderr bytes.Buffer

			code := relayapp.Main(t.Context(), tt.args, &stdout, &stderr, noEnv,
				relayapp.Build{Version: linkedVersion, Commit: linkedCommit, Date: linkedDate})

			assert.Equal(t, tt.wantCode, code)
			assert.Contains(t, stdout.String(), tt.wantStdout)
			assert.Contains(t, stderr.String(), tt.wantStderr)
		})
	}
}

func TestRunPrintsTheVersion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		build      relayapp.Build
		wantHeader string
	}{
		{
			name:       "a linked build prints what was linked, line by line",
			build:      relayapp.Build{Version: linkedVersion, Commit: linkedCommit, Date: linkedDate},
			wantHeader: "semaphore v9.8.7\ncommit: 0123abc\nbuilt: 2026-01-02T03:04:05Z\ngo: ",
		},
		{
			name:       "a build that links only a version has unknown for the rest",
			build:      relayapp.Build{Version: linkedVersion, Commit: "", Date: ""},
			wantHeader: "semaphore v9.8.7\ncommit: unknown\nbuilt: unknown\ngo: ",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var stdout bytes.Buffer

			code := relayapp.Main(t.Context(), []string{versionFlag}, &stdout, io.Discard, noEnv, tt.build)

			assert.Equal(t, 0, code)
			assert.True(t, strings.HasPrefix(stdout.String(), tt.wantHeader), stdout.String())
			assert.Regexp(t, `\nfips140: (true|false)\n$`, stdout.String())
		})
	}
}

// The format of the file is the format of the logs: "text" is logfmt.
func TestRun_LogFormat(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		format   string
		wantLine string
	}{
		{name: "text is logfmt", format: "text", wantLine: `msg="crypto mode" fips140=false`},
		{name: "json stays", format: extJSON, wantLine: `"msg":"crypto mode"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := startRelay(t, &rigOptions{extra: "observability:\n  logging: {format: " + tt.format + "}\n"})
			rig.awaitGeneration(1)
			rig.cancel()

			assert.Equal(t, 0, rig.awaitCode())
			assert.Contains(t, rig.stderr.String(), tt.wantLine)
		})
	}
}

// A file that can not be read when SIGHUP asks for a reload is refused and logged, and the relay keeps serving.
func TestRun_ReloadRefusesAFileThatDoesNotLoad(t *testing.T) {
	t.Parallel()

	var refuse atomic.Bool

	rig := startRelay(t, &rigOptions{readFile: func(path string) ([]byte, error) {
		if refuse.Load() {
			return nil, errLoad
		}

		return os.ReadFile(path)
	}})
	rig.awaitGeneration(1)

	refuse.Store(true)

	rig.reload <- struct{}{}

	require.Eventually(t, func() bool {
		return strings.Contains(rig.stderr.String(), "the reload of the bootstrap file was refused")
	}, waitBound, time.Millisecond, "the refusal is logged")
	assert.Contains(t, rig.stderr.String(), errLoad.Error())

	status, value := rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status, "the relay keeps serving")
	assert.InDelta(t, 1, value, 0)
}

// The relay binds the address of its file as written: brackets of an IPv6 host included. The binder gets a function
// that records the address and hands over a listener that is already bound.
func TestRunBindsTheConfiguredAddress(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		address     string
		wantAddress string
	}{
		{name: "ipv4 literal", address: "127.0.0.1:1031", wantAddress: "127.0.0.1:1031"},
		{name: "no host", address: ":1031", wantAddress: ":1031"},
		{name: "ipv6 wildcard in brackets", address: "[::]:1031", wantAddress: "[::]:1031"},
		{name: "ipv6 loopback in brackets", address: "[::1]:8080", wantAddress: "[::1]:8080"},
		{name: "host name", address: "localhost:1031", wantAddress: "localhost:1031"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			bound := make(chan string, 1)
			rig := startRelay(t, &rigOptions{
				boundAddress: bound,
				extra:        "server:\n  listeners:\n    - {name: api, address: \"" + tt.address + "\"}\n",
			})

			select {
			case address := <-bound:
				assert.Equal(t, tt.wantAddress, address)
			case <-time.After(waitBound):
				require.FailNow(t, "the relay did not bind", rig.stderr.String())
			}

			rig.awaitGeneration(1)

			status, _ := get(t, rig.opsURL+readyPath, nil)
			assert.Equal(t, http.StatusOK, status)
		})
	}
}

// A reload whose admin key reference does not resolve is rejected as a whole: the keys of the running set stay.
func TestReloadWithAnUnresolvedAdminKeyKeepsTheKeys(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{extra: "auth:\n  adminKeys: [" + adminKey + "]\n"})
	rig.awaitGeneration(1)

	require.True(t, rig.adminKnown(), "the admin key of the file is known")

	rig.writeConfig("auth:\n  adminKeys: [" + otherAdminKey + ", {fromEnv: ADMIN_MISSING}]\n")

	rig.reload <- struct{}{}

	timeout := time.After(waitBound)

	for {
		select {
		case res := <-rig.rounds:
			if res.Outcome != flagruntime.OutcomeRejected {
				continue
			}

			assert.Equal(t, flagruntime.CodeInvalidBootstrap, res.Code)
			assert.NotContains(t, res.Detail, otherAdminKey)

			assert.True(t, rig.adminKnown(), "the previous admin key still works")

			status, _ := rig.evaluate(otherAdminKey)
			assert.Equal(t, http.StatusUnauthorized, status, "the key of the rejected file is not known")

			return
		case <-timeout:
			require.FailNow(t, "the reload was not rejected")
		}
	}
}

//nolint:ireturn // implements the FS seam, which returns an interface
func (h *heldFS) Open(dir string) (statedir.Root, error) {
	root, err := h.FS.Open(dir)
	if err != nil {
		return nil, fmt.Errorf("open: %w", err)
	}

	return &heldRoot{Root: root, held: h}, nil
}

func (r *heldRoot) Close() error {
	err := r.Root.Close()

	r.held.closeOnce.Do(func() { close(r.held.closed) })

	if err != nil {
		return fmt.Errorf("close: %w", err)
	}

	return nil
}

func (r *heldRoot) Rename(oldname, newname string) error {
	r.held.once.Do(func() { close(r.held.entered) })
	<-r.held.release

	err := r.Root.Rename(oldname, newname)
	if err != nil {
		return fmt.Errorf("rename: %w", err)
	}

	return nil
}

// A state write that does not finish must not keep the process from exiting: the shutdown is bounded, says so, and
// the exit code is not zero.
func TestRunExitsWhenAStateWriteHoldsTheShutdown(t *testing.T) {
	t.Parallel()

	held := &heldFS{
		FS: statedir.NewOSFS(), entered: make(chan struct{}), release: make(chan struct{}),
		closed: make(chan struct{}),
	}
	cacheDir := filepath.Join(t.TempDir(), "state")
	rig := startRelay(t, &rigOptions{
		stateFS: held,
		flags:   []string{"--cache-dir=" + cacheDir},
	})

	// registered after the temp dir and the rig: it runs first. The held write ends, and the cleanup of the core
	// (it joins the writer, then closes the root) is awaited, so nothing writes when the directory is removed
	t.Cleanup(func() {
		close(held.release)

		select {
		case <-held.closed:
		case <-time.After(waitBound):
			assert.Fail(t, "the state writer was not joined")
		}
	})

	rig.awaitGeneration(1)

	select {
	case <-held.entered:
	case <-time.After(waitBound):
		require.FailNow(t, "no state write started", rig.stderr.String())
	}

	rig.cancel()

	// the timeout of the shutdown is the one of the file, and it ends when the test says so
	assert.Equal(t, bootstrap.DefaultShutdownTimeout, rig.awaitTimeout())
	(<-rig.timeoutEnd)()
	// the rest of the shutdown has a context of its own, made when the servers stopped: ended too
	(<-rig.timeoutEnd)()

	select {
	case code := <-rig.done:
		assert.Equal(t, 1, code)
	case <-time.After(waitBound):
		require.FailNow(t, "the relay did not exit while a state write was held")
	}

	assert.Contains(t, rig.stderr.String(), "the loops of the relay did not stop within the shutdown deadline")
}

// Handing a file to the engine is not an applied reload: the log says it is queued, and names where the outcome is.
func TestReloadLogsTheHandOverAsQueued(t *testing.T) {
	t.Parallel()

	rig := startRelay(t, &rigOptions{})
	rig.awaitGeneration(1)

	// the channel holds one request: when the third send returns, the loop took the second, so it ended the first
	for range 3 {
		rig.reload <- struct{}{}
	}

	assert.Contains(t, rig.stderr.String(), "reload queued")
	assert.NotContains(t, rig.stderr.String(), "was reloaded")
}

// --help prints every flag with its environment variable on stdout and exits 0; an unknown flag prints the usage on
// stderr and exits 2. The flags listed are the ones of the code's own flag set, and the ones of the documentation.
func TestRunHelpAndUsage(t *testing.T) {
	t.Parallel()

	want := flagNames(t, true)

	tests := []struct {
		name       string
		args       []string
		wantCode   int
		wantStdout bool
	}{
		{name: "long help", args: []string{helpFlag}, wantStdout: true},
		{name: "short help", args: []string{"-h"}, wantStdout: true},
		{name: unknownFlagText, args: []string{unknownFlag}, wantCode: exitUsage},
		{name: "unknown flag after --version", args: []string{versionFlag, unknownFlag}, wantCode: exitUsage},
		{name: "unknown flag before --version", args: []string{unknownFlag, versionFlag}, wantCode: exitUsage},
		{name: "unknown flag after --help", args: []string{helpFlag, unknownFlag}, wantCode: exitUsage},
		{
			name: "unknown flag after --version --help", args: []string{versionFlag, helpFlag, unknownFlag},
			wantCode: exitUsage,
		},
		{
			name: "unknown flag after --help --version", args: []string{helpFlag, versionFlag, unknownFlag},
			wantCode: exitUsage,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var stdout, stderr bytes.Buffer

			code := relayapp.Main(t.Context(), tt.args, &stdout, &stderr, noEnv, relayapp.Build{})
			assert.Equal(t, tt.wantCode, code)

			out := stderr.String()
			if tt.wantStdout {
				out = stdout.String()

				assert.Empty(t, stderr.String())
			} else {
				assert.Empty(t, stdout.String())
				assert.Contains(t, out, "unknown flag "+unknownFlag)
			}

			for _, name := range want {
				assert.Contains(t, out, name)
			}

			for _, env := range []string{
				bootstrap.EnvConfig, bootstrap.EnvLogLevel, bootstrap.EnvLogFormat, bootstrap.EnvListen,
				bootstrap.EnvOpsListen, bootstrap.EnvCacheDir,
			} {
				assert.Contains(t, out, env)
			}
		})
	}
}

// The documentation lists the flags of the relay: the list is the one of the code, so it can not drift.
func TestDocumentedFlagsAreTheFlagsOfTheCode(t *testing.T) {
	t.Parallel()

	page, err := os.ReadFile(filepath.Join("..", "..", "..", "docs", "userguide", "reference", "bootstrap-keys.md"))
	require.NoError(t, err)

	_, after, found := strings.Cut(string(page), "The flags are")
	require.True(t, found, "the page lists the flags")

	paragraph, _, _ := strings.Cut(after, "\n- ")

	matches := regexp.MustCompile("`(--[a-z-]+)`").FindAllStringSubmatch(paragraph, -1)
	documented := make([]string, 0, len(matches))

	for _, match := range matches {
		documented = append(documented, match[1])
	}

	assert.ElementsMatch(t, flagNames(t, false), documented)
}

// flagNames lists the flags that --help lists as --name; the answering flags (--help, --version) only when
// withAnswering is true.
func flagNames(t *testing.T, withAnswering bool) []string {
	t.Helper()

	var help bytes.Buffer

	require.Equal(t, 0, relayapp.Main(t.Context(), []string{helpFlag}, &help, io.Discard, noEnv, relayapp.Build{}))

	var names []string

	for _, match := range regexp.MustCompile(`(?m)^\s+(?:-\w, )?(--[a-z-]+)`).FindAllStringSubmatch(help.String(), -1) {
		if !withAnswering && (match[1] == versionFlag || match[1] == helpFlag) {
			continue
		}

		names = append(names, match[1])
	}

	return names
}

// awaitTimeout is the duration that the relay asked for the timeout of its shutdown.
func (r *relayRig) awaitTimeout() time.Duration {
	r.store.t.Helper()

	select {
	case d := <-r.timeoutFor:
		return d
	case <-time.After(waitBound):
		require.FailNow(r.store.t, "the relay did not start the timeout of the shutdown")

		return 0
	}
}

// readFileOf is the file reader of the rig: the one of the options, else the real one.
func readFileOf(ropts *rigOptions) func(string) ([]byte, error) {
	if ropts.readFile != nil {
		return ropts.readFile
	}

	return os.ReadFile
}

// scrapeStreams reads the change streams of the relay from its metrics: the series semaphore_streams_open (the
// streams that hold a slot) and semaphore_streams_registered (the clients that a change published now reaches), by
// transport. It asserts nothing, so that a condition can call it.
func scrapeStreams(
	ctx context.Context, client *http.Client, url string,
) (streamCounts, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+"/metrics", http.NoBody)
	if err != nil {
		return streamCounts{}, fmt.Errorf("request: %w", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		return streamCounts{}, fmt.Errorf("scrape: %w", err)
	}

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return streamCounts{}, fmt.Errorf("read: %w", err)
	}

	var counts streamCounts

	for line := range strings.SplitSeq(string(body), "\n") {
		for _, row := range []struct {
			into   *corehttp.ClientCounts
			series string
		}{{&counts.open, "semaphore_streams_open"}, {&counts.registered, "semaphore_streams_registered"}} {
			var value int

			switch {
			case strings.HasPrefix(line, row.series+`{transport="sse"} `):
				//nolint:errcheck // best-effort parse; mismatch fails next assertion
				_, _ = fmt.Sscanf(strings.TrimPrefix(line, row.series+`{transport="sse"} `), "%d", &value)
				row.into.SSE = value
			case strings.HasPrefix(line, row.series+`{transport="websocket"} `):
				//nolint:errcheck // best-effort parse; mismatch fails next assertion
				_, _ = fmt.Sscanf(strings.TrimPrefix(line, row.series+`{transport="websocket"} `), "%d", &value)
				row.into.Websocket = value
			}
		}
	}

	return counts, nil
}

// awaitOpen waits until the relay reports the given open change streams.
func (r *relayRig) awaitOpen(t *testing.T, want corehttp.ClientCounts, msg string) {
	t.Helper()

	awaitOpenStreams(t, testclient.New(t), r.opsURL, want, msg)
}

// awaitOpenStreams is awaitOpen with the client and the URL of the test (a TLS client).
func awaitOpenStreams(
	t *testing.T, client *http.Client, url string, want corehttp.ClientCounts, msg string,
) {
	t.Helper()

	require.Eventually(t, func() bool {
		counts, err := scrapeStreams(t.Context(), client, url)

		// a stream holds its slot before it is registered: both series reach the count, the registered one last
		return err == nil && counts.open == want && counts.registered == want
	}, waitBound, time.Millisecond, msg)
}
