package fleet_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"runtime"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/controlplane/s3publish"
	"github.com/blackbirdworks/semaphore/internal/fleet"
	"github.com/blackbirdworks/semaphore/internal/loadtest/relay"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

const (
	// sizeEnv selects the size of the fleet: small (default, the pull request run) or full (the scheduled run).
	sizeEnv = "SEMAPHORE_FLEET_SIZE"
	// serialEnv marks the tests that must not run in parallel with others.
	serialEnv = "SEMAPHORE_FLEET_SERIAL"
	// seed selects the fleet of the tests.
	seed = 84
	// channel and connection are the channel of the manifest and the name of the connection of the bootstrap file.
	channel    = "stable"
	connection = "control"
	// workers is the number of goroutines that evaluate the flag sets; a flag set is served by one worker.
	workers = 8
	// maxProblems bounds the problems that a worker keeps: the count is exact, the text is for the first ones.
	maxProblems = 5
	// settleBound bounds the wait for the goroutines of the run to end; it is a failure bound, never a pause.
	settleBound = 30 * time.Second
	settleTick  = 50 * time.Millisecond
	// sdkDefault is the default value that /v1 requests carry, served back for a flag that is not active.
	sdkDefault = "dflt"

	reasonDisabled = "DISABLED"
	variantDefault = "SdkDefault"
)

// Phases of the run, as the workers see them: the reload is not published, being published, observed on the relay.
const (
	phaseBefore int32 = iota
	phaseDuring
	phaseAfter
)

// fleetStore is where the content of a run is published, and how the relay reaches it.
type fleetStore struct {
	// api is the publisher's view of the store.
	api s3publish.API
	// env resolves the secrets of the connection.
	env map[string]string
	// release is called at the end of the run.
	release func()
	// connection is the YAML mapping of the connection of the bootstrap file.
	connection string
	bucket     string
}

var errStatus = errors.New("unexpected status")

// stats is what one worker saw.
type stats struct {
	problems []string
	tallies  [3]fleet.Tally
	requests int
	failures int
	changed  int
}

func (s *stats) problemf(format string, args ...any) {
	s.failures++

	if len(s.problems) < maxProblems {
		s.problems = append(s.problems, fmt.Sprintf(format, args...))
	}
}

// ofrepResult is an OFREP evaluation result.
type ofrepResult struct {
	Value     any    `json:"value"`
	Key       string `json:"key"`
	Reason    string `json:"reason"`
	Variant   string `json:"variant"`
	ErrorCode string `json:"errorCode"`
}

// evalResult is the answer of POST /v1/feature/{key}/eval.
type evalResult struct {
	Value     any    `json:"value"`
	Variation string `json:"variationType"`
	Reason    string `json:"reason"`
	ErrorCode string `json:"errorCode"`
	Failed    bool   `json:"failed"`
}

// runner evaluates the flag sets of a fleet through a relay.
type runner struct {
	client  *http.Client
	fleet   *fleet.Fleet
	trigger chan struct{}
	base    string
	sent    atomic.Int64
	// triggerAt is the number of requests after which the reload is published.
	triggerAt int64
	once      sync.Once
	phase     atomic.Int32
}

func (r *runner) post(ctx context.Context, path, key string, body, out any) error {
	data, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("encode: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, r.base+path, bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Api-Key", key)

	resp, err := r.client.Do(req)
	if err != nil {
		return fmt.Errorf("send: %w", err)
	}

	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w %d: %s", errStatus, resp.StatusCode, raw)
	}

	return json.Unmarshal(raw, out)
}

// verdict says which generations a response may have been served from, given the phase before the request was sent and
// after the answer came: before the reload was published only the first, after it was observed only the new one, and
// in between either.
func verdict(pre, post int32) []int {
	switch {
	case post == phaseBefore:
		return []int{fleet.First}
	case pre == phaseAfter:
		return []int{fleet.Reload}
	default:
		return []int{fleet.First, fleet.Reload}
	}
}

// accept reports whether the result is what the expectation says; inactive is the value of an inactive flag.
func accept(want *fleet.Expectation, variant, reason string, value, inactive any) bool {
	if want.Kind == fleet.KindInactive {
		return variant == variantDefault && reason == reasonDisabled && reflect.DeepEqual(value, inactive)
	}

	return want.Matches(variant, value, reflect.DeepEqual)
}

// judge checks one result against the generations that may have served it and records the outcome.
func (r *runner) judge(
	res *stats,
	what string,
	flag *fleet.Flag,
	ctx *fleet.Context,
	gens []int,
	pre int32,
	got *ofrepResult,
	inactive any,
) {
	res.requests++

	var matched []int

	wants := make([]fleet.Expectation, len(gens))

	for i, gen := range gens {
		wants[i] = flag.Expect(gen, ctx, r.fleet.Now())
		if accept(&wants[i], got.Variant, got.Reason, got.Value, inactive) {
			matched = append(matched, gen)
		}
	}

	if len(matched) == 0 {
		res.problemf(
			"%s %s %s: got %q %v (%s), want %+v for generations %v",
			what,
			flag.Key,
			ctx.Key,
			got.Variant,
			got.Value,
			got.Reason,
			wants,
			gens,
		)

		return
	}

	if len(gens) == 1 {
		res.tallies[gens[0]].Add(&wants[0], got.Variant)

		if gens[0] == fleet.Reload && pre == phaseAfter && flag.Changes() {
			res.changed++
		}
	}
}

// evaluateSet evaluates every flag of the set for every context through the three endpoints.
func (r *runner) evaluateSet(ctx context.Context, res *stats, set *fleet.Set) {
	for i := range set.Contexts {
		evc := &set.Contexts[i]
		evalCtx := map[string]any{"targetingKey": evc.Key, "plan": evc.Plan, attrCountry: evc.Country}
		v1Ctx := map[string]any{"key": evc.Key, "custom": evc.Attrs()}

		pre := r.phase.Load()

		var bulk struct {
			Flags []ofrepResult `json:"flags"`
		}

		err := r.post(ctx, "/ofrep/v1/evaluate/flags", set.APIKey, map[string]any{"context": evalCtx}, &bulk)
		r.count()

		if err != nil {
			res.problemf("bulk %s %s: %v", set.Name, evc.Key, err)
		} else {
			r.judgeBulk(res, set, evc, pre, verdict(pre, r.phase.Load()), bulk.Flags)
		}

		for _, flag := range set.Flags {
			if ctx.Err() != nil {
				return
			}

			r.evaluateFlag(ctx, res, set, flag, evc, evalCtx, v1Ctx)
		}
	}
}

func (r *runner) judgeBulk(res *stats, set *fleet.Set, evc *fleet.Context, pre int32, gens []int, got []ofrepResult) {
	byKey := make(map[string]*ofrepResult, len(got))
	for i := range got {
		byKey[got[i].Key] = &got[i]
	}

	if len(got) != len(set.Flags) {
		res.problemf("bulk %s %s: %d flags, want %d", set.Name, evc.Key, len(got), len(set.Flags))
	}

	for _, flag := range set.Flags {
		found, ok := byKey[flag.Key]
		if !ok {
			res.problemf("bulk %s %s: flag %s is missing", set.Name, evc.Key, flag.Key)

			continue
		}

		// a flag that is not active is listed with its reason, and without a value
		r.judge(res, "bulk", flag, evc, gens, pre, found, nil)
	}
}

func (r *runner) evaluateFlag(
	ctx context.Context,
	res *stats,
	set *fleet.Set,
	flag *fleet.Flag,
	evc *fleet.Context,
	evalCtx, v1Ctx map[string]any,
) {
	pre := r.phase.Load()

	var single ofrepResult

	err := r.post(ctx, "/ofrep/v1/evaluate/flags/"+flag.Key, set.APIKey, map[string]any{"context": evalCtx}, &single)
	r.count()

	if err != nil {
		res.problemf("ofrep %s %s: %v", flag.Key, evc.Key, err)
	} else {
		r.judge(res, "ofrep", flag, evc, verdict(pre, r.phase.Load()), pre, &single, nil)
	}

	pre = r.phase.Load()

	var eval evalResult

	err = r.post(ctx, "/v1/feature/"+flag.Key+"/eval", set.APIKey,
		map[string]any{"evaluationContext": v1Ctx, "defaultValue": sdkDefault}, &eval)
	r.count()

	switch {
	case err != nil:
		res.problemf("v1 %s %s: %v", flag.Key, evc.Key, err)
	case eval.Failed:
		res.problemf("v1 %s %s: failed %s", flag.Key, evc.Key, eval.ErrorCode)
	default:
		got := ofrepResult{Value: eval.Value, Variant: eval.Variation, Reason: eval.Reason}
		r.judge(res, "v1", flag, evc, verdict(pre, r.phase.Load()), pre, &got, sdkDefault)
	}
}

// count counts a request and, once enough were sent, signals that the reload may be published.
func (r *runner) count() {
	if r.sent.Add(1) >= r.triggerAt {
		r.once.Do(func() { close(r.trigger) })
	}
}

// worker evaluates its flag sets until it finished a pass that started after the reload was observed.
func (r *runner) worker(ctx context.Context, res *stats, sets []*fleet.Set) {
	for ctx.Err() == nil {
		after := r.phase.Load() == phaseAfter

		for _, set := range sets {
			r.evaluateSet(ctx, res, set)
		}

		if after {
			return
		}
	}
}

// settle waits until the goroutines of the process are no more than before the run, and fails with their stacks.
func settle(t *testing.T, baseline int) {
	t.Helper()

	if tr, ok := http.DefaultTransport.(*http.Transport); ok {
		tr.CloseIdleConnections()
	}

	// Eventually runs the condition in a goroutine of its own, which is counted too
	ok := assert.Eventually(t, func() bool { return runtime.NumGoroutine() <= baseline+1 }, settleBound, settleTick,
		"goroutines left after the shutdown")
	if !ok {
		var dump bytes.Buffer

		_ = pprof.Lookup("goroutine").WriteTo(&dump, 1)

		t.Logf("goroutines now %d, before the run %d:\n%s", runtime.NumGoroutine(), baseline, dump.String())
	}
}

// publish writes generation gen of the fleet through the publisher and returns the manifest generation written.
func publish(ctx context.Context, pub *s3publish.Publisher, flt *fleet.Fleet, gen int) (uint64, error) {
	objects, err := flt.Objects(gen)
	if err != nil {
		return 0, fmt.Errorf("generate: %w", err)
	}

	req := s3publish.Request{Objects: make([]s3publish.Object, len(objects))}
	for i := range objects {
		req.Objects[i] = s3publish.Object{
			Name: objects[i].Name, Kind: objects[i].Kind, Format: controlplane.FormatYAML, Body: objects[i].Body,
		}
	}

	res, err := pub.Publish(ctx, req)
	if err != nil {
		return 0, fmt.Errorf("publish: %w", err)
	}

	return res.Generation, nil
}

// sizeFromEnv is the size that the environment asks for: small unless SEMAPHORE_FLEET_SIZE says full.
func sizeFromEnv(t *testing.T) fleet.Size {
	t.Helper()

	name := fleet.NameSmall
	if v := strings.TrimSpace(os.Getenv(sizeEnv)); v != "" {
		name = v
	}

	size, err := fleet.SizeNamed(name)
	require.NoError(t, err)

	return size
}

// runFleet is the fleet end-to-end test on a store: it publishes the first generation, starts a relay on it,
// evaluates every flag set in parallel through the three endpoints, publishes the reload in the middle, and checks
// every result against the generator.
func runFleet(t *testing.T, store *fleetStore) {
	t.Helper()

	baseline := runtime.NumGoroutine()
	flt, err := fleet.New(&fleet.Config{Now: clock.Now(), Size: sizeFromEnv(t), Seed: seed})
	require.NoError(t, err)

	pub, err := s3publish.New(
		store.api,
		&s3publish.Config{Bucket: store.bucket, Channel: channel, Connection: connection},
	)
	require.NoError(t, err)

	gen, err := publish(t.Context(), pub, flt, fleet.First)
	require.NoError(t, err)
	require.EqualValues(t, 1, gen)

	rel, err := relay.StartDocument(
		fleet.Bootstrap(store.connection, pub.ManifestKey(), channel),
		func(name string) (string, bool) {
			v, ok := store.env[name]

			return v, ok
		},
		&relay.Options{Listen: true},
	)
	require.NoError(t, err)

	transport := &http.Transport{MaxIdleConnsPerHost: workers}
	run := &runner{
		client: &http.Client{Transport: transport}, fleet: flt, base: rel.BaseURL, trigger: make(chan struct{}),
		triggerAt: int64(flt.Size().FlagSets*flt.Size().Contexts*(1+2*flt.Size().FlagsPerSet)) / 2,
	}

	ctx, cancel := context.WithCancel(t.Context())
	stat := make([]*stats, min(workers, len(flt.Sets)))

	var wg sync.WaitGroup

	var stopOnce sync.Once

	stop := func() {
		stopOnce.Do(func() {
			cancel()
			wg.Wait()
			transport.CloseIdleConnections()
			rel.Close()

			if store.release != nil {
				store.release()
			}
		})
	}
	defer stop()

	require.NoError(t, getOK(ctx, run, "/readyz"))

	for w := range stat {
		stat[w] = &stats{}

		var sets []*fleet.Set

		for i := w; i < len(flt.Sets); i += len(stat) {
			sets = append(sets, flt.Sets[i])
		}

		wg.Go(func() { run.worker(ctx, stat[w], sets) })
	}

	select {
	case <-run.trigger:
	case <-ctx.Done():
		require.Fail(t, "the run was cancelled before the reload")
	}

	run.phase.Store(phaseDuring)

	gen, err = publish(ctx, pub, flt, fleet.Reload)
	require.NoError(t, err)
	require.EqualValues(t, 2, gen)

	served, err := rel.Refresh(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 2, served, "the generation the relay reports after the refresh")

	run.phase.Store(phaseAfter)
	wg.Wait()

	total := &stats{}
	for _, seen := range stat {
		total.requests += seen.requests
		total.failures += seen.failures
		total.changed += seen.changed
		total.problems = append(total.problems, seen.problems...)

		for g := range total.tallies {
			total.tallies[g].Merge(&seen.tallies[g])
		}
	}

	assert.Empty(t, total.problems, "%d results differ from the generator", total.failures)
	assert.Zero(t, total.failures)
	assert.Greater(t, total.requests, int(run.triggerAt), "requests")
	assert.Positive(t, total.changed, "results of changed flags served after the reload")

	for _, g := range []int{fleet.First, fleet.Reload} {
		mean, bound := total.tallies[g].Expected()
		assert.True(t, total.tallies[g].Check(), "generation %d: %d of %d split results served the first variation, "+
			"expected %.1f within %.1f", g, total.tallies[g].Hits, total.tallies[g].Samples, mean, bound)
		assert.Positive(t, total.tallies[g].Samples, "split results of generation %d", g)
	}

	stop()
	settle(t, baseline)
}

func getOK(ctx context.Context, r *runner, path string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.base+path, http.NoBody)
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}

	resp, err := r.client.Do(req)
	if err != nil {
		return fmt.Errorf("send: %w", err)
	}

	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%w %d", errStatus, resp.StatusCode)
	}

	return nil
}
