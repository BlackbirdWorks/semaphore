package relaycore_test

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/memhttp"
)

const (
	// waitBound bounds every wait of the tests; it is a failure bound, never a pause.
	waitBound = 30 * time.Second

	// stuckBound guards a test that waits for an event of the core: it fails a stuck test and never decides a result.
	stuckBound = time.Minute

	connName      = "control"
	flagName      = "f"
	objA          = "flags-a"
	objB          = "flags-b"
	hookEnv       = "HOOK_URL"
	publicSetYAML = "public: true\n"
)

// labelKey is the key of the profiler label that the tests put on the goroutines of a core.
const labelKey = "relaycore-test"

// azureKeyEnv is the variable that holds the account key in the bootstrap files of the Azure tests.
const azureKeyEnv = "AZKEY"

const (
	flagSetOne = "one"
	flagSetTwo = "two"
	hostHome   = "home.test"
	// portOther is the port of the other origin of the redirect tests: the same host on another port is another
	// origin (another host is refused by an earlier rule of the policy).
	portOther     = ":8443"
	hostGitHub    = "gh.test"
	hostRepo      = "repo.test"
	typeHTTP      = "http"
	typeBitbucket = "bitbucket"
	typeGitLab    = "gitlab"
	// problemKept is the reason of a flag set file that the store stopped serving.
	problemKept = "the object does not exist; the last version is kept"
)

// tickScheduler is the scheduler of the reader that the test drives: a round per tick, no timer.
//
// The change source runs a loop for each source. Each loop that waits is named by its wake channel (one for each
// loop), so the test knows which loops wait and a loop that comes back before the others cannot count twice. A tick
// goes to the loops that wait now, one tick for each.
type tickScheduler struct {
	// entered says that a loop began to wait: it holds one token at most, and the reader of it looks at who waits.
	entered chan struct{}
	waiting map[<-chan struct{}]chan struct{}
	mu      sync.Mutex
}

// recorder is the exporter manager of the tests: it keeps the events it is given.
type recorder struct {
	exporter.NoDrops

	got chan *exporter.FeatureEvent
}

// publication is what a test writes into the store: flag files by name, segments files by name, and one flag set file
// for each flag set.
type publication struct {
	t     *testing.T
	put   func(key string, data []byte)
	flags map[string][]byte
	// segments are the segments files, by name; none by default.
	segments map[string][]byte
	sets     []flagspec.FlagSet
	gen      uint64
}

// rig is a core that runs on a bootstrap file, with the reader driven by the test.
type rig struct {
	wantShutdownErr error
	core            *relaycore.Core
	sched           *tickScheduler
	rounds          chan flagruntime.RoundResult
	exports         *recorder
	runDone         chan error
	cancel          context.CancelFunc
	// seen says what settle and refresh found, in order, for the dump of a failed test: see [rig.observed].
	seen  []string
	lanes int
	// bubble says that the rig lives in a synctest bubble: it waits for the whole bubble to be idle, on the fake
	// clock, and never polls.
	bubble bool
}

// syncBuffer is a log destination that several goroutines write.
type syncBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

// steppedClock is the clock of the request limits: it moves when the test moves it.
type steppedClock struct{ at atomic.Int64 }

// prefixCase is one row of the flag source tests of a cloud store: the connection has no prefix, or this one.
type prefixCase struct {
	name   string
	prefix string
}

func newTickScheduler() *tickScheduler {
	return &tickScheduler{entered: make(chan struct{}, 1), waiting: map[<-chan struct{}]chan struct{}{}}
}

func (s *tickScheduler) Wait(ctx context.Context, _ time.Duration, wake <-chan struct{}) error {
	tick := make(chan struct{}, 1)

	s.mu.Lock()
	s.waiting[wake] = tick
	s.mu.Unlock()

	select {
	case s.entered <- struct{}{}:
	default:
	}

	select {
	case <-wake:
		s.leave(wake, tick)

		return nil
	case <-ctx.Done():
		s.leave(wake, tick)

		return fmt.Errorf("tick scheduler: %w", ctx.Err())
	case <-tick:
		return nil
	}
}

// leave removes the loop from the ones that wait, unless a tick did.
func (s *tickScheduler) leave(wake <-chan struct{}, tick chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.waiting[wake] == tick {
		delete(s.waiting, wake)
	}
}

func (s *tickScheduler) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.waiting)
}

// await waits until at least want loops wait.
func (s *tickScheduler) await(want int, bound time.Duration) bool {
	timeout := time.After(bound)

	for s.count() < want {
		select {
		case <-s.entered:
		case <-timeout:
			return false
		}
	}

	return true
}

// tick lets the loops that wait go on, one tick for each.
func (s *tickScheduler) tick() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for wake, tick := range s.waiting {
		tick <- struct{}{}

		delete(s.waiting, wake)
	}
}

// QueueEvents adds the events one by one.
func (r *recorder) QueueEvents(batch []events.Event) { exporter.AddEach(r, batch) }

// AddEvent keeps the feature events: the exporters of the tests take no other type.
func (r *recorder) AddEvent(event events.Event) {
	if feature, ok := event.(*exporter.FeatureEvent); ok {
		r.got <- feature
	}
}

func (*recorder) Start() {}

func (*recorder) Stop(context.Context) error { return nil }

// publish writes every file, then the flag set files. The relay finds them on its next pass.
func (p *publication) publish() {
	p.t.Helper()

	p.gen++

	for name, data := range p.flags {
		p.put("flags/"+name+".yaml", data)
	}

	for name, data := range p.segments {
		p.put("segments/"+name+".yaml", data)
	}

	for i := range p.sets {
		set := &p.sets[i]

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

		if len(set.SegmentSources) > 0 {
			_, _ = doc.WriteString("segments:\n")

			for _, source := range set.SegmentSources {
				_, _ = doc.WriteString("  - {key: segments/" + source + ".yaml}\n")
			}
		}

		p.put("flagsets/"+set.Name+".yaml", []byte(doc.String()))
	}
}

// flagsYAML is a flags object with the flag f, valued v, that tracks its evaluations.
func flagsYAML(value int) []byte {
	return fmt.Appendf(nil, "%s:\n  variations:\n    v: %d\n  defaultRule:\n    variation: v\n  trackEvents: true\n",
		flagName, value)
}

func filePut(t *testing.T, dir string) func(string, []byte) {
	t.Helper()

	var writes atomic.Int64

	return func(key string, data []byte) {
		path := filepath.Join(dir, key)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
		require.NoError(t, os.WriteFile(path, data, 0o600))

		// the file store marks a version by its size and its modification time: two writes that the kernel stamps in the
		// same clock tick, of the same size, would be one version. Every write gets a time of its own.
		stamp := time.Unix(1_700_000_000+writes.Add(1), 0)
		require.NoError(t, os.Chtimes(path, stamp, stamp))
	}
}

// fileDoc is a bootstrap file whose flag source is a directory.
func fileDoc(dir, cacheDir string) string {
	doc := "version: 2\nconnections:\n  " + connName + ": {type: file, path: " + dir + "}\n" + controlDoc(
		connName,
		cacheDir,
	)

	return doc
}

// fileDocQuiet is fileDoc without the notifier, for the tests in a bubble.
func fileDocQuiet(dir, cacheDir string) string {
	return "version: 2\nconnections:\n  " + connName + ": {type: file, path: " + dir + "}\n" +
		quietTail("    - {connection: "+connName+", prefix: flagsets/}\n", cacheDir)
}

func controlDoc(conn, cacheDir string) string {
	doc := "flagSets:\n  sources:\n    - {connection: " + conn + ", prefix: flagsets/}\n  jitter: 0\n"
	if cacheDir != "" {
		doc += "cacheDir: " + cacheDir + "\n"
	}

	return doc + "exporters:\n  tracked: {kind: log}\nnotifiers:\n  hook: {kind: webhook, endpointUrl: {fromEnv: " +
		hookEnv + "}}\n"
}

func secretOptions(env map[string]string) bootstrap.LoadOptions {
	return bootstrap.LoadOptions{LookupEnv: func(name string) (string, bool) {
		v, ok := env[name]

		return v, ok
	}}
}

func parse(t *testing.T, doc string, opts bootstrap.LoadOptions) *bootstrap.Config {
	t.Helper()

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	require.NoError(t, err)

	return cfg
}

// newDeps are the dependencies of a rig; the caller can adjust them before New.
func newDeps(t *testing.T, opts bootstrap.LoadOptions) (*relaycore.Deps, *rig) {
	t.Helper()

	return newDepsIn(t, opts, false)
}

// newBubbleDeps are the dependencies of a rig that runs inside a synctest bubble: the test calls it from the body
// of [synctest.Test], with the T of that body.
func newBubbleDeps(t *testing.T, opts bootstrap.LoadOptions) (*relaycore.Deps, *rig) {
	t.Helper()

	return newDepsIn(t, opts, true)
}

func newDepsIn(t *testing.T, opts bootstrap.LoadOptions, bubble bool) (*relaycore.Deps, *rig) {
	t.Helper()

	harness := &rig{
		bubble:  bubble,
		sched:   newTickScheduler(),
		rounds:  make(chan flagruntime.RoundResult, 256),
		exports: &recorder{got: make(chan *exporter.FeatureEvent, 256)},
		runDone: make(chan error, 1),
	}

	return &relaycore.Deps{
		Scheduler: harness.sched, NoConnectionChecks: bubble,
		Secrets: opts, Hostname: "host",
		NewManager: func(string, exporter.Config, *slog.Logger) events.EventManager {
			return harness.exports
		},
		Hooks:       flagruntime.Hooks{AfterRound: func(res flagruntime.RoundResult) { harness.rounds <- res }},
		TunePolling: func(cfg *polling.Config) { cfg.Concurrency = 1 },
	}, harness
}

// start builds the core and runs it; the cleanup shuts it down.
func (r *rig) start(t *testing.T, cfg *bootstrap.Config, deps *relaycore.Deps) {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	r.cancel = cancel

	// the change source runs a loop for each source, and one for the flags section of the file; a file with none has
	// one loop that says so
	r.lanes = max(len(cfg.FlagSets.Sources)+boolInt(cfg.Flags != nil), 1)

	core, err := relaycore.New(ctx, cfg, deps)
	require.NoError(t, err)

	r.core = core

	go func() { r.runDone <- core.Run(ctx) }()

	t.Cleanup(func() {
		cancel()

		stop, stopCancel := context.WithTimeout(context.Background(), waitBound)
		defer stopCancel()

		shutErr := core.Shutdown(stop)
		if r.wantShutdownErr != nil {
			require.ErrorIs(t, shutErr, r.wantShutdownErr)

			return
		}

		require.NoError(t, shutErr)
	})
}

// rows runs each row of the table as a parallel subtest of its own, in a synctest bubble: the body gets the T of the
// bubble and builds everything with it.
func rows[R any](t *testing.T, table map[string]R, body func(t *testing.T, row R)) {
	t.Helper()

	for name, row := range table {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) { body(t, row) })
		})
	}
}

func boolInt(b bool) int {
	if b {
		return 1
	}

	return 0
}

// settle waits until every loop of the reader ended a round and waits for its next tick.
func (r *rig) settle(t *testing.T) {
	t.Helper()

	if r.bubble {
		synctest.Wait()

		return
	}

	ended := r.sched.await(max(r.lanes, 1), waitBound)
	r.seen = append(r.seen, fmt.Sprintf("settle: lanes parked in their wait for a tick=%t (lanes %d)", ended, r.lanes))

	if !ended {
		require.FailNow(t, "the reader did not end its round")
	}
}

// poll ticks the reader once and waits for its round to end.
func (r *rig) poll(t *testing.T) {
	t.Helper()

	if r.bubble {
		// every loop waits for its tick once the bubble is idle, and the whole pass is over when it is idle again
		synctest.Wait()
		r.sched.tick()
		synctest.Wait()

		return
	}

	if !r.sched.await(max(r.lanes, 1), waitBound) {
		require.FailNow(t, "the change source is not waiting for a tick")
	}

	r.refresh(t)
}

// refresh asks the sources for a pass through [relaycore.Core.Refresh], which returns when the flag data has handled
// the end of the pass and the engine decided on what it left: the wait is on the events of the core, never on a
// clock. The bound is a guard against a stuck test, not part of the property.
func (r *rig) refresh(t *testing.T) {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), stuckBound)
	defer cancel()

	res, err := r.core.Refresh(ctx)
	r.seen = append(r.seen, fmt.Sprintf("refresh: poll=%+v running generation=%d engine=%+v err=%v",
		res.Poll, res.Running, res.Engine, err))

	require.NoError(t, err, "the pass that the test asked for did not end and was not decided")
}

// awaitServes waits until the key is served from the route with the value, on the rounds of the engine: each round
// that ends is an event, and the value is looked at after each. The bound only fails a stuck test.
func (r *rig) awaitServes(t *testing.T, key string, route flagruntime.Route, want any) {
	t.Helper()

	stuck := time.After(stuckBound)

	for {
		got, gotRoute := r.value(key)
		if gotRoute == route && assert.ObjectsAreEqualValues(want, got) {
			return
		}

		select {
		case <-r.rounds:
		case <-stuck:
			require.FailNow(t, "the key was not served as awaited",
				"key %q: want route %v value %v, have route %v value %v", key, route, want, gotRoute, got)
		}
	}
}

// awaitGeneration waits for the engine to apply the generation.
func (r *rig) awaitGeneration(t *testing.T, gen uint64) {
	t.Helper()

	r.awaitGenerationWithin(t, gen, waitBound)
}

// awaitFirstPull waits until every source reported once and the engine applied what the first pull produced, and
// returns the generation that is served then. The sources are independent, so how many generations the first pull
// took depends on the order of their answers: a test counts from the one it returns.
func (r *rig) awaitFirstPull(t *testing.T) uint64 {
	t.Helper()

	if r.bubble {
		synctest.Wait()
		require.True(t, r.core.Status().FlagSources.Data.Ready, "every source reported once")
	} else {
		// a pass that the core hands back once the flag data handled it: after it every source has reported
		r.refresh(t)
		require.True(t, r.core.Status().FlagSources.Data.Ready, "every source reported once")
	}

	gen := r.core.Status().FlagSources.Data.Generation
	r.awaitGeneration(t, gen)

	return gen
}

// awaitGenerationWithin waits for the engine to apply the generation, at most for the bound.
func (r *rig) awaitGenerationWithin(t *testing.T, gen uint64, bound time.Duration) {
	t.Helper()

	if r.bubble {
		synctest.Wait()

		for {
			select {
			case res := <-r.rounds:
				if res.Outcome == flagruntime.OutcomeApplied && res.Generation == gen {
					return
				}
			default:
				require.FailNow(t, "the engine did not apply the generation", "generation %d", gen)
			}
		}
	}

	timeout := time.After(bound)

	for {
		select {
		case res := <-r.rounds:
			if res.Outcome == flagruntime.OutcomeApplied && res.Generation == gen {
				return
			}
		case <-timeout:
			require.FailNow(t, "the engine did not apply the generation", "generation %d", gen)
		}
	}
}

// value evaluates the flag of the flag set that a key routes to.
func (r *rig) value(key string) (any, flagruntime.Route) {
	set, route := r.core.Holder().Load().Route(key)
	if set == nil {
		return nil, route
	}

	//nolint:errcheck // test asserts returned value or details directly
	res, _ := r.core.Evaluator().
		RawVariation(context.Background(), set, flagName, ffcontext.NewEvaluationContext("user"), nil)

	return res.Value, route
}

// goroutinesLabelled counts the goroutines that carry the label.
func goroutinesLabelled(key, value string) []string {
	var profile bytes.Buffer

	//nolint:errcheck // in-memory buffer write never fails
	_ = pprof.Lookup("goroutine").WriteTo(&profile, 1)

	var out []string

	for group := range strings.SplitSeq(profile.String(), "\n\n") {
		for line := range strings.SplitSeq(group, "\n") {
			raw, found := strings.CutPrefix(line, "# labels: ")
			if !found {
				continue
			}

			var labels map[string]string
			if json.Unmarshal([]byte(raw), &labels, jsonkit.Lenient()) == nil && labels[key] == value {
				out = append(out, group)
			}
		}
	}

	return out
}

// settledGoroutines gives the goroutines of the label a bounded number of yields to end.
func settledGoroutines(value string) []string {
	var left []string

	for range 500 {
		left = goroutinesLabelled(labelKey, value)
		if len(left) == 0 {
			return nil
		}

		for range 200 {
			runtime.Gosched()
		}
	}

	return left
}

// awaitResult waits for the result of a Run, bounded.
func awaitResult(t *testing.T, done <-chan error) error {
	t.Helper()

	select {
	case err := <-done:
		return err
	case <-time.After(waitBound):
		require.FailNow(t, "Run did not return")
	}

	return nil
}

// awaitRun waits for Run to return nil.
func (r *rig) awaitRun(t *testing.T) {
	t.Helper()

	require.NoError(t, awaitResult(t, r.runDone))
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	got, err := b.buf.Write(p)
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

func (c *steppedClock) Now() time.Time { return time.Unix(0, c.at.Load()).UTC() }

func (c *steppedClock) Advance(d time.Duration) { c.at.Add(int64(d)) }

// prefixCases are the rows of the flag source tests of the cloud stores.
func prefixCases() []prefixCase {
	return []prefixCase{{name: "no connection prefix"}, {name: "a connection prefix", prefix: "teams/a"}}
}

// hookNetwork is an in-memory network with the endpoint of the webhook notifier ([hookURL]) on it.
func hookNetwork() *memhttp.Net {
	network := memhttp.New()
	network.Handle(
		"hook.test",
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }),
	)

	return network
}

// webNet is an in-memory network with the webhook endpoint and the handlers by host.
func webNet(handlers map[string]http.Handler) *memhttp.Net {
	network := hookNetwork()
	for host, handler := range handlers {
		network.Handle(host, handler)
	}

	return network
}

// hostRequests are the URLs that the network received for the host, in order.
func hostRequests(network *memhttp.Net, host string) []string {
	var urls []string

	for _, req := range network.Requests() {
		if strings.HasPrefix(req.URL, "https://"+host+"/") {
			urls = append(urls, req.URL)
		}
	}

	return urls
}
