package fleet_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"runtime"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/fleet"
	"github.com/blackbirdworks/semaphore/internal/loadtest/relay"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	// sizeEnv selects the size of the fleet: small (default, the pull request run) or full (the scheduled run).
	sizeEnv = "SEMAPHORE_FLEET_SIZE"
	// serialEnv marks the tests that must not run in parallel with others.
	serialEnv = "SEMAPHORE_FLEET_SERIAL"
	// seed selects the fleet of the tests.
	seed = 84
	// keyTargeting is the targeting key of an OFREP context.
	keyTargeting = "targetingKey"
	// workers is the number of goroutines that evaluate the flag sets; a flag set is served by one worker.
	workers = 8
	// maxProblems bounds the problems that a worker keeps: the count is exact, the text is for the first ones.
	maxProblems = 5
	// settleBound bounds the wait for the goroutines of the run to end; it is a failure bound, never a pause.
	settleBound = 30 * time.Second
	settleTick  = 50 * time.Millisecond
	// readySeconds bounds the start of the relay on the first generation (5 minutes): 30,000 flags with -race are slow.
	readySeconds = 300
	// sdkDefault is the default value that /v1 requests carry, served back for a flag that is not active.
	sdkDefault = "dflt"

	// bodyContext is the field of an OFREP request that holds the evaluation context.
	bodyContext = "context"

	reasonDisabled = "DISABLED"
	variantDefault = "SdkDefault"
)

// Phases of the run, as the workers see them: the reload is not published, being published, observed on the relay.
const (
	phaseBefore int32 = iota
	phaseDuring
	phaseAfter
)

const (
	// streamPath is the change stream of the flag sets, and configurationPath the flag configuration for local
	// evaluation.
	streamPath        = "/stream/v1/sse/flag/change"
	configurationPath = "/v1/flag/configuration"
	// eventRefetch is the type of the event that tells a client to evaluate again, as OFREP defines it.
	eventRefetch = "refetchEvaluation"
	// watchedSets is the number of flag sets that have a stream client and a configuration check.
	watchedSets = 3
	// eventBuffer holds the events of a stream until the test reads them.
	eventBuffer = 8
)

// stampBase is the base of the text of a stamp.
const stampBase = 36

// fleetStore is where the files of a run are written, and how the relay reaches them.
type fleetStore struct {
	// put writes one file of the store.
	put func(ctx context.Context, key string, data []byte) error
	// remove deletes one file of the store.
	remove func(ctx context.Context, key string) error
	// env resolves the secrets of the connection.
	env map[string]string
	// release is called at the end of the run.
	release func()
	// written are the keys of the files the last write left, so that a file that a generation no longer has is removed.
	written map[string]struct{}
	// connection is the YAML mapping of the connection of the bootstrap file.
	connection string
}

// statusError is an answer with a status other than 200.
type statusError struct {
	Body []byte
	Code int
}

// stats is what one worker saw.
type stats struct {
	problems []string
	requests int
	failures int
	changed  int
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

// v1Ctx is the evaluation context of a /v1 request.
type v1Ctx struct {
	Custom map[string]any `json:"custom"`
	Key    string         `json:"key"`
}

// v1Request is the body of a /v1 evaluation request.
type v1Request struct {
	EvaluationContext v1Ctx  `json:"evaluationContext"`
	DefaultValue      string `json:"defaultValue"`
}

// idler is a client of the relay with connections that it keeps: the load transport and the transport of the watchers
// are two of them, and a connection of either keeps its goroutines.
type idler interface{ CloseIdleConnections() }

// streamEvent is an event of the change stream: the id of the frame (the ETag of the configuration that it announces)
// and its payload.
type streamEvent struct {
	Error error
	ID    string
	Type  string `json:"type"`
	ETag  string `json:"etag"`
}

// watcher is a client of the change stream of a flag set.
type watcher struct {
	set    *fleet.Set
	events chan streamEvent
	done   chan struct{}
	cancel context.CancelFunc
	// configETag is the ETag that the flag configuration of the set had before the reload.
	configETag string
}

// configuration is the answer of the flag configuration endpoint.
type configuration struct {
	flags  map[string]jsontext.Value
	etag   string
	status int
}

// watchers is the stream clients and the configuration checks of the sampled flag sets of a run.
type watchers struct {
	client *http.Client
	list   []*watcher
	once   sync.Once
}

func (e *statusError) Error() string { return fmt.Sprintf("unexpected status %d: %s", e.Code, e.Body) }

func (s *stats) problemf(format string, args ...any) {
	s.failures++

	if len(s.problems) < maxProblems {
		s.problems = append(s.problems, fmt.Sprintf(format, args...))
	}
}

func (r *runner) post(ctx context.Context, path, key string, body, out any) error {
	data, err := json.Marshal(body, jsonkit.Wire())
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

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return &statusError{Code: resp.StatusCode, Body: raw}
	}

	callErr := json.Unmarshal(raw, out, jsonkit.Lenient())
	if callErr != nil {
		return fmt.Errorf("unmarshal: %w", callErr)
	}

	return nil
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

// mismatch describes how a result differs from the expectation (variant, value, reason and error code are all
// compared), or returns "" when it is the expected one. ofrep says which endpoint answered: the OFREP endpoints report
// a collapsed reason. inactive is the value of an inactive flag.
func mismatch(want *fleet.Expectation, ofrep bool, got *ofrepResult, inactive any) string {
	wantReason := want.Reason
	if ofrep {
		wantReason = want.OFREPReason()
	}

	wantVariant, wantValue := want.Variant, want.Value

	if want.Kind == fleet.KindInactive {
		wantVariant, wantValue = variantDefault, inactive
	}

	switch {
	case got.Variant != wantVariant:
		return fmt.Sprintf("variant %q, want %q", got.Variant, wantVariant)
	case !reflect.DeepEqual(got.Value, wantValue):
		return fmt.Sprintf("value %v, want %v", got.Value, wantValue)
	case got.Reason != wantReason:
		return fmt.Sprintf("reason %q, want %q", got.Reason, wantReason)
	case got.ErrorCode != "":
		return fmt.Sprintf("error code %q, want none", got.ErrorCode)
	}

	return ""
}

// check compares a result with what generation gen expects for the flag and the context: "" when it is the one.
func (r *runner) check(
	what string,
	flag *fleet.Flag,
	ctx *fleet.Context,
	gen int,
	got *ofrepResult,
	inactive any,
) string {
	if got.Key != "" && got.Key != flag.Key {
		return fmt.Sprintf("answered for the flag %q", got.Key)
	}

	want := flag.Expect(gen, ctx, r.fleet.Now())

	return mismatch(&want, what != "v1", got, inactive)
}

// seenChange counts a result served from the new generation after the reload was observed, for a flag whose result
// for this context differs between the generations.
func (r *runner) seenChange(res *stats, flag *fleet.Flag, ctx *fleet.Context, gens []int, pre int32) {
	if len(gens) != 1 || gens[0] != fleet.Reload || pre != phaseAfter {
		return
	}

	first, reload := flag.Expect(fleet.First, ctx, r.fleet.Now()), flag.Expect(fleet.Reload, ctx, r.fleet.Now())
	if first.Variant != reload.Variant || first.Reason != reload.Reason {
		res.changed++
	}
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

	reasons := make([]string, 0, len(gens))

	for _, gen := range gens {
		why := r.check(what, flag, ctx, gen, got, inactive)
		if why == "" {
			r.seenChange(res, flag, ctx, gens, pre)

			return
		}

		reasons = append(reasons, fmt.Sprintf("generation %d: %s", gen, why))
	}

	res.problemf("%s %s %s: %s", what, flag.Key, ctx.Key, strings.Join(reasons, "; "))
}

// evaluateSet evaluates every flag of the set for every context through the three endpoints.
func (r *runner) evaluateSet(ctx context.Context, res *stats, set *fleet.Set) {
	r.foreign(ctx, res, set)

	for i := range set.Contexts {
		evc := &set.Contexts[i]
		evalCtx := ofrepContext(evc)
		v1Value := v1Context(evc.Key, evc)

		pre := r.phase.Load()

		var bulk struct {
			Flags []ofrepResult `json:"flags"`
		}

		err := r.post(ctx, "/ofrep/v1/evaluate/flags", set.APIKey, map[string]any{bodyContext: evalCtx}, &bulk)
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

			r.evaluateFlag(ctx, res, set, flag, evc, evalCtx, v1Value)
		}
	}
}

// foreign asks for a flag of another set with the key of this one: the answer must be a failure, never a result.
func (r *runner) foreign(ctx context.Context, res *stats, set *fleet.Set) {
	i := slices.Index(r.fleet.Sets, set)

	other := r.fleet.Sets[(i+1)%len(r.fleet.Sets)]
	if other == set {
		return
	}

	evc := &set.Contexts[0]
	body := map[string]any{bodyContext: map[string]any{keyTargeting: evc.Key}}

	var out ofrepResult

	err := r.post(ctx, "/ofrep/v1/evaluate/flags/"+other.Flags[0].Key, set.APIKey, body, &out)

	var status *statusError

	switch {
	case err == nil:
		res.problemf("foreign %s: the key evaluated the flag %s of %s", set.Name, other.Flags[0].Key, other.Name)
	case !errors.As(err, &status):
		res.problemf("foreign %s: %v", set.Name, err)
	case status.Code != http.StatusNotFound || !strings.Contains(string(status.Body), "FLAG_NOT_FOUND"):
		res.problemf("foreign %s: status %d %s, want 404 FLAG_NOT_FOUND", set.Name, status.Code, status.Body)
	}
}

// judgeBulk checks a bulk response: exactly the flags of the set, each once, all from one generation.
func (r *runner) judgeBulk(res *stats, set *fleet.Set, evc *fleet.Context, pre int32, gens []int, got []ofrepResult) {
	res.requests++

	byKey := make(map[string]*ofrepResult, len(got))
	for i := range got {
		byKey[got[i].Key] = &got[i]
	}

	if len(got) != len(set.Flags) || len(byKey) != len(set.Flags) {
		res.problemf(
			"bulk %s %s: %d flags (%d distinct), want %d",
			set.Name,
			evc.Key,
			len(got),
			len(byKey),
			len(set.Flags),
		)

		return
	}

	reasons := make([]string, 0, len(gens))

	for _, gen := range gens {
		why := ""

		for _, flag := range set.Flags {
			found, ok := byKey[flag.Key]
			if !ok {
				why = "flag " + flag.Key + " is missing"

				break
			}

			// a flag that is not active is listed with its reason, and without a value
			why = r.check("bulk", flag, evc, gen, found, nil)
			if why != "" {
				why = flag.Key + ": " + why

				break
			}
		}

		if why == "" {
			for _, flag := range set.Flags {
				r.seenChange(res, flag, evc, gens, pre)
			}

			return
		}

		reasons = append(reasons, fmt.Sprintf("generation %d: %s", gen, why))
	}

	res.problemf(
		"bulk %s %s: no generation explains the whole response: %s",
		set.Name,
		evc.Key,
		strings.Join(reasons, "; "),
	)
}

func (r *runner) evaluateFlag(
	ctx context.Context,
	res *stats,
	set *fleet.Set,
	flag *fleet.Flag,
	evc *fleet.Context,
	evalCtx map[string]any,
	v1Value v1Ctx,
) {
	pre := r.phase.Load()

	var single ofrepResult

	err := r.post(ctx, "/ofrep/v1/evaluate/flags/"+flag.Key, set.APIKey, map[string]any{bodyContext: evalCtx}, &single)
	r.count()

	if err != nil {
		res.problemf("ofrep %s %s: %v", flag.Key, evc.Key, err)
	} else {
		r.judge(res, "ofrep", flag, evc, verdict(pre, r.phase.Load()), pre, &single, nil)
	}

	pre = r.phase.Load()

	var eval evalResult

	err = r.post(ctx, "/v1/feature/"+flag.Key+"/eval", set.APIKey,
		v1Body(v1Value), &eval)
	r.count()

	switch {
	case err != nil:
		res.problemf("v1 %s %s: %v", flag.Key, evc.Key, err)
	case eval.Failed:
		res.problemf("v1 %s %s: failed %s", flag.Key, evc.Key, eval.ErrorCode)
	default:
		got := ofrepResult{Value: eval.Value, Variant: eval.Variation, Reason: eval.Reason, ErrorCode: eval.ErrorCode}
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

// ofrepContext is the evaluation context of an OFREP request.
func ofrepContext(evc *fleet.Context) map[string]any {
	return map[string]any{keyTargeting: evc.Key, attrPlan: evc.Plan, attrCountry: evc.Country}
}

// v1Context is the evaluation context of a /v1 request, for the user key.
func v1Context(user string, evc *fleet.Context) v1Ctx {
	return v1Ctx{Key: user, Custom: evc.Attrs()}
}

// v1Body is the body of a /v1 evaluation request.
func v1Body(evaluationContext v1Ctx) v1Request {
	return v1Request{EvaluationContext: evaluationContext, DefaultValue: sdkDefault}
}

// settle waits until the goroutines of the process are no more than before the run, and fails with their stacks. The
// idle connections of every client of the run are closed once, before the first look and after the run has stopped:
// closing them at each look would hide a server that keeps its side of an idle connection after its shutdown, as the
// goroutines of the server are counted too.
func settle(t *testing.T, baseline int, clients ...idler) {
	t.Helper()

	for _, client := range clients {
		client.CloseIdleConnections()
	}

	// Eventually runs the condition in a goroutine of its own, which is counted too
	ok := assert.Eventually(t, func() bool { return runtime.NumGoroutine() <= baseline+1 }, settleBound, settleTick,
		"goroutines left after the shutdown")
	if !ok {
		var dump bytes.Buffer

		//nolint:errcheck // in-memory buffer write never fails
		_ = pprof.Lookup("goroutine").WriteTo(&dump, 1)

		t.Logf("goroutines now %d, before the run %d:\n%s", runtime.NumGoroutine(), baseline, dump.String())
	}
}

// writeGeneration writes generation gen of the fleet, and the extra files, to the store: the flag files first and the
// flag set files last, so that a flag set file never names a flag file that is not there yet. A file that the
// generation
// no longer has is removed. The relay finds the change at its next pass.
func writeGeneration(ctx context.Context, store *fleetStore, flt *fleet.Fleet, gen int, extra ...fleet.File) error {
	files, err := flt.Files(gen)
	if err != nil {
		return fmt.Errorf("generate: %w", err)
	}

	files = append(files, extra...)

	// the flag files, then the flag set files, each in key order
	slices.SortStableFunc(files, func(a, b fleet.File) int {
		first, second := strings.HasPrefix(a.Key, fleet.FlagSetsPrefix), strings.HasPrefix(b.Key, fleet.FlagSetsPrefix)

		switch {
		case first == second:
			return strings.Compare(a.Key, b.Key)
		case first:
			return 1
		default:
			return -1
		}
	})

	next := make(map[string]struct{}, len(files))

	for _, file := range files {
		err = store.put(ctx, file.Key, file.Body)
		if err != nil {
			return fmt.Errorf("put %s: %w", file.Key, err)
		}

		next[file.Key] = struct{}{}
	}

	for key := range store.written {
		if _, kept := next[key]; !kept {
			err = store.remove(ctx, key)
			if err != nil {
				return fmt.Errorf("remove %s: %w", key, err)
			}
		}
	}

	store.written = next

	return nil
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

// runFleet is the fleet end-to-end test on a store: it writes the first generation, starts a relay on it,
// evaluates every flag set in parallel through the three endpoints, writes the reload in the middle, and checks
// every result against the generator.
func runFleet(t *testing.T, store *fleetStore) {
	t.Helper()

	baseline := runtime.NumGoroutine()
	flt, err := fleet.New(&fleet.Config{Now: clock.Now(), Size: sizeFromEnv(t), Seed: seed})
	require.NoError(t, err)

	require.NoError(t, writeGeneration(t.Context(), store, flt, fleet.First))

	rel, err := relay.StartDocument(
		fleet.Bootstrap(store.connection),
		func(name string) (string, bool) {
			v, ok := store.env[name]

			return v, ok
		},
		&relay.Options{Listen: true, ReadySeconds: readySeconds},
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

	var watching *watchers

	stop := func() {
		stopOnce.Do(func() {
			cancel()
			wg.Wait()
			transport.CloseIdleConnections()

			if watching != nil {
				watching.closeAll(t, rel)
			}

			rel.Close()

			if store.release != nil {
				store.release()
			}
		})
	}
	defer stop()

	require.NoError(t, getOK(ctx, run, rel.OpsURL+"/readyz"))

	// a stream client and a configuration check for a sample of the sets that the reload changes
	sample := changedSets(flt, watchedSets)
	require.NotEmpty(t, sample, "the reload changes a flag set")

	watching = openWatchers(ctx, t, rel.BaseURL, sample)
	watching.requireQuiet(t)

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

	require.NoError(t, writeGeneration(ctx, store, flt, fleet.Reload))

	served, err := rel.Refresh(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 2, served, "the generation the relay reports after the refresh")

	run.phase.Store(phaseAfter)

	eventCtx, cancelEvents := context.WithTimeout(ctx, settleBound)
	watching.check(eventCtx, t, rel.BaseURL, flt.Now())
	cancelEvents()

	wg.Wait()

	total := &stats{}
	for _, seen := range stat {
		total.requests += seen.requests
		total.failures += seen.failures
		total.changed += seen.changed
		total.problems = append(total.problems, seen.problems...)
	}

	assert.Empty(t, total.problems, "%d results differ from the generator", total.failures)
	assert.Zero(t, total.failures)
	assert.Greater(t, total.requests, int(run.triggerAt), "requests")
	assert.GreaterOrEqual(t, total.changed, wantChanged(flt),
		"results of changed flags served after the reload (the last pass has every one of them)")

	stop()
	settle(t, baseline, transport, watching.client)
}

// wantChanged is the number of results that differ between the generations in one full pass: the last pass of every
// worker starts after the reload was observed, so it serves all of them from the new generation.
func wantChanged(flt *fleet.Fleet) int {
	total := 0

	for _, set := range flt.Sets {
		for i := range set.Contexts {
			for _, flag := range set.Flags {
				first := flag.Expect(fleet.First, &set.Contexts[i], flt.Now())
				reload := flag.Expect(fleet.Reload, &set.Contexts[i], flt.Now())

				if first.Variant != reload.Variant || first.Reason != reload.Reason {
					total += 3 // the bulk response, the OFREP answer and the eval answer
				}
			}
		}
	}

	return total
}

// getOK sends a GET to the URL and returns an error when the answer is not 200.
func getOK(ctx context.Context, r *runner, target string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, http.NoBody)
	if err != nil {
		return fmt.Errorf("request: %w", err)
	}

	resp, err := r.client.Do(req)
	if err != nil {
		return fmt.Errorf("send: %w", err)
	}

	//nolint:errcheck // drains response body for connection reuse in test
	_, _ = io.Copy(io.Discard, resp.Body)
	//nolint:errcheck // best-effort cleanup in test teardown
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return &statusError{Code: resp.StatusCode}
	}

	return nil
}

// openWatcher connects to the change stream of the set, with its key, and reads the events in the background until
// the watcher is closed. It returns once the stream is open: a change that is published after that is sent to it.
func openWatcher(
	ctx context.Context, client *http.Client, base string, set *fleet.Set,
) (*watcher, error) {
	streamCtx, cancel := context.WithCancel(ctx)

	req, err := http.NewRequestWithContext(streamCtx, http.MethodGet, base+streamPath, http.NoBody)
	if err != nil {
		cancel()

		return nil, fmt.Errorf("request: %w", err)
	}

	req.Header.Set("X-Api-Key", set.APIKey)

	resp, err := client.Do(req)
	if err != nil {
		cancel()

		return nil, fmt.Errorf("connect: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = resp.Body.Close()

		cancel()

		return nil, &statusError{Code: resp.StatusCode}
	}

	w := &watcher{set: set, events: make(chan streamEvent, eventBuffer), done: make(chan struct{}), cancel: cancel}

	go w.consume(resp)

	return w, nil
}

// consume reads the stream until it ends, and closes its body.
func (w *watcher) consume(resp *http.Response) {
	defer close(w.done)
	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	w.read(resp.Body)
}

// read parses the frames of the stream: "id: ..." then "data: {...}". Comments and the retry field carry no event.
func (w *watcher) read(body io.Reader) {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(nil, maxLine)

	var id string

	for scanner.Scan() {
		line := scanner.Text()

		if value, ok := strings.CutPrefix(line, "id: "); ok {
			id = value

			continue
		}

		data, ok := strings.CutPrefix(line, "data: ")
		if !ok {
			continue
		}

		var payload struct {
			Type string `json:"type"`
			ETag string `json:"etag"`
		}

		err := json.Unmarshal([]byte(data), &payload, jsonkit.Lenient())
		w.events <- streamEvent{ID: id, Type: payload.Type, ETag: payload.ETag, Error: err}
	}
}

// close ends the stream and waits for its reader.
func (w *watcher) close() {
	w.cancel()
	<-w.done
}

// configure asks for the flag configuration of the set, with the ETag of an earlier answer in If-None-Match when it
// has one.
func configure(
	ctx context.Context, client *http.Client, base string, set *fleet.Set, ifNoneMatch string,
) (*configuration, error) {
	req, err := http.NewRequestWithContext(
		ctx, http.MethodPost, base+configurationPath, bytes.NewReader([]byte(`{}`)),
	)
	if err != nil {
		return nil, fmt.Errorf("request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Api-Key", set.APIKey)

	if ifNoneMatch != "" {
		req.Header.Set("If-None-Match", ifNoneMatch)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("send: %w", err)
	}

	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = resp.Body.Close() }()

	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read: %w", err)
	}

	got := &configuration{status: resp.StatusCode, etag: resp.Header.Get("ETag")}
	if resp.StatusCode != http.StatusOK {
		return got, nil
	}

	var body struct {
		Flags map[string]jsontext.Value `json:"flags"`
	}

	err = json.Unmarshal(raw, &body, jsonkit.Lenient())
	if err != nil {
		return nil, fmt.Errorf("decode: %w", err)
	}

	got.flags = body.Flags

	return got, nil
}

// changedSets returns up to count flag sets that the reload changes: a flag of the set gives another result for the
// first context after it. Their configuration is another document, so it has another ETag and an event is sent.
func changedSets(flt *fleet.Fleet, count int) []*fleet.Set {
	var out []*fleet.Set

	for _, set := range flt.Sets {
		if len(out) == count {
			break
		}

		for _, flag := range set.Flags {
			first := flag.Expect(fleet.First, &set.Contexts[0], flt.Now())
			reload := flag.Expect(fleet.Reload, &set.Contexts[0], flt.Now())

			if first.Variant != reload.Variant || first.Reason != reload.Reason {
				out = append(out, set)

				break
			}
		}
	}

	return out
}

// closeAll ends every stream, once, and waits until the relay counts none open: the library that serves the streams
// blocks a goroutine for a client that leaves while the server closes its streams, so the relay is stopped after.
func (group *watchers) closeAll(t *testing.T, rel *relay.Relay) {
	t.Helper()

	group.once.Do(func() {
		for _, w := range group.list {
			w.close()
		}

		group.client.CloseIdleConnections()

		assert.Eventually(t, func() bool {
			return rel.OpenStreams() == 0
		}, settleBound, settleTick, "streams still open on the relay")
	})
}

// openWatchers connects a stream client for each sampled set and reads its configuration, before the reload: the
// answer has an ETag, and the same request with that ETag is answered 304.
func openWatchers(
	ctx context.Context, t *testing.T, base string, sets []*fleet.Set,
) *watchers {
	t.Helper()

	group := &watchers{client: &http.Client{Transport: &http.Transport{}}}

	for _, set := range sets {
		w, err := openWatcher(ctx, group.client, base, set)
		require.NoError(t, err, set.Name)

		group.list = append(group.list, w)

		first, err := configure(ctx, group.client, base, set, "")
		require.NoError(t, err, set.Name)
		assert.Equal(t, http.StatusOK, first.status, set.Name+": configuration")
		assert.NotEmpty(t, first.etag, set.Name+": ETag of the configuration")
		assert.Len(t, first.flags, len(set.Flags), set.Name+": flags of the configuration")

		again, err := configure(ctx, group.client, base, set, first.etag)
		require.NoError(t, err, set.Name)
		assert.Equal(t, http.StatusNotModified, again.status, set.Name+": the same ETag is not modified")

		w.configETag = first.etag
	}

	return group
}

// check runs after the reload was served: every stream client got the event of the change, with the ETag of the new
// configuration as its id, and the flag configuration answers the new version with a new ETag, and 304 for it.
func (group *watchers) check(ctx context.Context, t *testing.T, base string, now time.Time) {
	t.Helper()

	for _, w := range group.list {
		name := w.set.Name

		select {
		case event := <-w.events:
			require.NoError(t, event.Error, name)
			assert.Equal(t, eventRefetch, event.Type, name+": event type")
			assert.NotEmpty(t, event.ETag, name+": the event names the configuration")
			// the id is the version of the configuration, and the stamp of the dates that passed when the flag set has some
			wantID := event.ETag
			if stamp := stampOf(w.set, now); stamp != "" {
				wantID += "~" + stamp
			}

			assert.Equal(t, wantID, event.ID, name+": the id is the version and the stamp of the dates passed")
			assert.Regexp(t, `^[0-9a-f]+$`, event.ETag, name+": the version is the hash of the flag set")

			current, err := configure(ctx, group.client, base, w.set, w.configETag)
			require.NoError(t, err, name)
			assert.Equal(t, http.StatusOK, current.status, name+": the old ETag does not match")
			assert.NotEmpty(t, current.etag, name+": ETag of the new configuration")
			assert.NotEqual(t, w.configETag, current.etag, name+": the new configuration has a new ETag")
			assert.Len(t, current.flags, len(w.set.Flags), name+": flags of the new configuration")

			same, err := configure(ctx, group.client, base, w.set, current.etag)
			require.NoError(t, err, name)
			assert.Equal(t, http.StatusNotModified, same.status, name+": the new ETag is not modified")
		case <-ctx.Done():
			require.Fail(t, "no event on the stream of "+name)
		}
	}
}

// stampOf is the stamp that the relay puts in the event id of a flag set at the instant: the date of the latest
// boundary that has passed (the date of a step, the start or the end of an experimentation window; a progressive
// rollout is no boundary), in nanoseconds in base 36, or none.
func stampOf(set *fleet.Set, now time.Time) string {
	var latest time.Time

	passed := func(date time.Time) {
		if !date.After(now) && date.After(latest) {
			latest = date
		}
	}

	for i := range set.Flags {
		def := set.Flags[i].Def(2)

		for _, step := range def.Steps {
			passed(step.At)
		}

		if def.Window != nil {
			passed(def.Window.Start)
			passed(def.Window.End)
		}
	}

	if latest.IsZero() {
		return ""
	}

	return strconv.FormatInt(latest.UnixNano(), stampBase)
}

// requireQuiet checks that no stream client got an event yet: nothing changed since the streams were opened.
func (group *watchers) requireQuiet(t *testing.T) {
	t.Helper()

	for _, w := range group.list {
		select {
		case event := <-w.events:
			require.Fail(t, "an event before the reload", "%s: %+v", w.set.Name, event)
		default:
		}
	}
}
