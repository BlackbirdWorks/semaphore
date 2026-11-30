package corehttp_test

import (
	"fmt"
	"log/slog"
	"net/http"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/events"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/testhelpers/allocguard"
)

// hotBudget is one row of the allocation guard of the hot paths: one request through the whole handler chain of the
// relay, without a network, sent again from a request that is built once, so the figure is the one of the chain.
type hotBudget struct {
	// handler is the chain that the request goes through.
	handler http.Handler
	name    string
	method  string
	path    string
	body    string
	// key is the API key of the request; empty is the key of the default flag set.
	key string
	// newKey sends a new targeting key with every request (the keys are made before the measure), as the traffic of many
	// users does; without it the same request is sent again, so the row is the cost of a user that comes back.
	newKey bool
	// ifNoneMatch makes a conditional request (the tag of the answer of the same request).
	ifNoneMatch bool
	// noRace leaves the row out of a build with the race detector: the row evaluates many queries, and the detector
	// drops one item in four that is put back in the pool of their maps, at random, so the figure is not stable there.
	noRace bool
	// wantStatus is the status of the answer: a row that does not hold it measured another path.
	wantStatus int
	// wantAllocs is the allocations per request; wantRaceAllocs the figure of a build with the race detector, which
	// counts more.
	wantAllocs     float64
	wantRaceAllocs float64
}

// TestHotPaths_AllocationsBudget is the allocation guard of the relay evaluation endpoints. The figure of a row is the
// number of allocations of one request: it is measured the way that makes it deterministic (the least
// of 100 single requests with the garbage collector off, so a goroutine of the runtime that allocates meanwhile never
// adds to it, and no collection empties the pools).
//
// What the least of 100 can hide: an allocation that a request makes only now and then (one in more than 100
// requests, or only when a pool is empty, a cache is cold or a buffer has to grow). The figure is the cost of a request
// that finds everything in place, which is the steady state of the relay and the cost that a regression moves. A cost
// that is paid once is not a per request cost and the guard does not see it either.
//
// A row fails only when its figure is more than 10% above the budget (one more for a budget under 10). The budget
// is the figure that was measured, and the rest is headroom.
//   - The figure rose: the change allocates more on a hot path. Remove the allocation. If it is needed, say why in the
//     pull request, and set the new figure here, in the row and in the race row.
//   - The figure fell by more than 10%: the test logs a hint, it does not fail. Lower the budget so that the gain is
//     kept.
//
// To read the figures of every row after a change, run
// `go test -run TestHotPaths_AllocationsBudget -v ./cmd/relayproxy/corehttp`: it prints them (the race figures with
// -race). The test is not parallel on purpose (t.Chdir forbids it, and AllocsPerRun counts the allocations of the
// parallel tests too).
func TestHotPaths_AllocationsBudget(t *testing.T) {
	t.Chdir(t.TempDir())

	// The rows "on the tier" evaluate flags whose queries read the attribute "tier", so every key takes the same path
	// through them (with a query on the key, as in the rows without "on the tier", only one user matches). They come
	// twice. "same key again" sends one user over and over: the map of a query context keeps the box of the last key it
	// was filled from (see flagdef.queryMap), so a query evaluation of the same user allocates less than the evaluation
	// of a new user does. "new key" sends a different user with every request, which is the normal traffic: its figure
	// is the one that production pays.
	//
	// The flag sets have no query: the engine takes the maps of its query contexts from a sync.Pool, which the race
	// detector empties at random (one put in four), so a request that evaluates a query allocates one more or less from
	// one run to the next under -race. The one row with a query is a single evaluation (its own flag set), where the
	// least of many runs is the figure without a miss.
	small := newV2With(t, &v2Options{flags: poolFreeFlagsYAML(100)})
	large := newV2With(t, &v2Options{flags: poolFreeFlagsYAML(1000)})
	querying := newV2With(t, &v2Options{flags: loadtest.ManyFlagsYAML(3)})
	querying100 := newV2With(t, &v2Options{flags: loadtest.ManyFlagsYAML(100)})
	// the flags on the tier are a second flag set of the same relays, for another key: a relay of its own would add its
	// background work to the process, which the measure counts
	addTierSet(t, querying, 3)
	addTierSet(t, querying100, 100)

	collecting := buildV2(t, &v2Options{flags: loadtest.ManyFlagsYAML(10)},
		func(string, exporter.Config, *slog.Logger) events.EventManager { return sinkManager{} })
	chain, _ := small.chain(t)

	collectBody := func(count int) string {
		return `{"meta":{},"events":[` + strings.TrimSuffix(strings.Repeat(hotEventFormat+",", count), ",") + `]}`
	}

	tests := []hotBudget{
		{name: "OFREP single, no rule", handler: small.handler, method: http.MethodPost, wantStatus: http.StatusOK,
			path: "/ofrep/v1/evaluate/flags/flag-0", body: hotContextBody, wantAllocs: 33, wantRaceAllocs: 33},
		{name: "OFREP single, query", handler: querying.handler, method: http.MethodPost, wantStatus: http.StatusOK,
			path: pathSingleQuery, body: hotContextBody, wantAllocs: 34, wantRaceAllocs: 34},
		{name: "OFREP single, query on the tier, same key again", handler: querying.handler, key: otherKey,
			method: http.MethodPost, wantStatus: http.StatusOK, path: pathSingleQuery, body: hotContextBody,
			wantAllocs: 34, wantRaceAllocs: 34},
		{name: "OFREP single, query on the tier, new key", handler: querying.handler, key: otherKey,
			method: http.MethodPost, wantStatus: http.StatusOK, path: pathSingleQuery, body: hotContextBody,
			newKey: true, wantAllocs: 36, wantRaceAllocs: 36},
		{
			name:           "OFREP single, percentage",
			handler:        querying.handler,
			method:         http.MethodPost,
			wantStatus:     http.StatusOK,
			path:           "/ofrep/v1/evaluate/flags/flag-2",
			body:           hotContextBody,
			wantAllocs:     33,
			wantRaceAllocs: 33,
		},
		{name: "OFREP bulk, 100 flags", handler: small.handler, method: http.MethodPost, wantStatus: http.StatusOK,
			path: pathBulk, body: hotContextBody, wantAllocs: 129, wantRaceAllocs: 130},
		{name: "OFREP bulk, 1000 flags", handler: large.handler, method: http.MethodPost, wantStatus: http.StatusOK,
			path: pathBulk, body: hotContextBody, wantAllocs: 1029, wantRaceAllocs: 1030},
		{
			name:           "OFREP bulk 304, 1000 flags",
			handler:        large.handler,
			method:         http.MethodPost,
			path:           pathBulk,
			body:           hotContextBody,
			ifNoneMatch:    true,
			wantStatus:     http.StatusNotModified,
			wantAllocs:     22,
			wantRaceAllocs: 22,
		},
		{name: "OFREP bulk, 100 flags, a third with a query", handler: querying100.handler, method: http.MethodPost,
			path: pathBulk, body: hotContextBody, wantStatus: http.StatusOK, wantAllocs: 130, noRace: true},
		{name: "OFREP bulk, 100 flags, a third with a query on the tier, same key again",
			handler: querying100.handler, key: otherKey, method: http.MethodPost, path: pathBulk, body: hotContextBody,
			wantStatus: http.StatusOK, wantAllocs: 162, noRace: true},
		{name: "OFREP bulk, 100 flags, a third with a query on the tier, new key",
			handler: querying100.handler, key: otherKey, method: http.MethodPost, path: pathBulk, body: hotContextBody,
			newKey: true, wantStatus: http.StatusOK, wantAllocs: 163, noRace: true},
		{name: "version 1 all flags, 100 flags, a third with a query", handler: querying100.handler,
			method: http.MethodPost, path: pathAllFlags, body: hotAllBody, wantStatus: http.StatusOK, wantAllocs: 240,
			noRace: true},
		{name: "version 1 all flags, 100 flags, a third with a query on the tier, same key again",
			handler: querying100.handler, key: otherKey, method: http.MethodPost, path: pathAllFlags, body: hotAllBody,
			wantStatus: http.StatusOK, wantAllocs: 272, noRace: true},
		{name: "version 1 all flags, 100 flags, a third with a query on the tier, new key",
			handler: querying100.handler, key: otherKey, method: http.MethodPost, path: pathAllFlags, body: hotAllBody,
			newKey: true, wantStatus: http.StatusOK, wantAllocs: 273, noRace: true},
		{name: "version 1 single", handler: small.handler, method: http.MethodPost, wantStatus: http.StatusOK,
			path: "/v1/feature/flag-0/eval", body: hotEvalBody, wantAllocs: 27, wantRaceAllocs: 27},
		{name: "version 1 all flags, 100 flags", handler: small.handler, method: http.MethodPost,
			path: pathAllFlags, body: hotAllBody, wantStatus: http.StatusOK, wantAllocs: 239, wantRaceAllocs: 239},
		{name: "version 1 all flags, 1000 flags", handler: large.handler, method: http.MethodPost,
			path: pathAllFlags, body: hotAllBody, wantStatus: http.StatusOK, wantAllocs: 2050, wantRaceAllocs: 2050},
		{name: "flag change", handler: large.handler, method: http.MethodGet, path: pathChange,
			wantStatus: http.StatusOK, wantAllocs: 21, wantRaceAllocs: 21},
		{name: "flag change 304", handler: large.handler, method: http.MethodGet, path: pathChange,
			ifNoneMatch: true, wantStatus: http.StatusNotModified, wantAllocs: 22, wantRaceAllocs: 22},
		{name: "flag configuration, 1 flag", handler: large.handler, method: http.MethodPost, path: pathConfig,
			body: `{"flags":["flag-0"]}`, wantStatus: http.StatusOK, wantAllocs: 31, wantRaceAllocs: 31},
		{name: "flag configuration, 1000 flags", handler: large.handler, method: http.MethodPost, path: pathConfig,
			body: `{}`, wantStatus: http.StatusOK, wantAllocs: 30, wantRaceAllocs: 30},
		{name: "flag configuration 304", handler: large.handler, method: http.MethodPost, path: pathConfig,
			body: `{}`, ifNoneMatch: true, wantStatus: http.StatusNotModified, wantAllocs: 29, wantRaceAllocs: 29},
		{name: "collector, 1 event", handler: collecting.handler, method: http.MethodPost, path: pathCollector,
			body: collectBody(1), wantStatus: http.StatusOK, wantAllocs: 35, wantRaceAllocs: 35},
		{name: "collector, 100 events", handler: collecting.handler, method: http.MethodPost, path: pathCollector,
			body: collectBody(100), wantStatus: http.StatusOK, wantAllocs: 431, wantRaceAllocs: 431},
		{name: "refusal, wrong key", handler: chain, method: http.MethodPost, path: pathBulk,
			body: hotContextBody, wantStatus: http.StatusUnauthorized, wantAllocs: 7, wantRaceAllocs: 7},
	}

	for _, tt := range tests {
		if raceBuild && tt.noRace {
			continue
		}

		tag := ""
		if tt.ifNoneMatch {
			tag = tagOf(t, tt.handler, &tt)
		}

		lean := newLeanRequest(t, tt.method, tt.path, tt.body, tag)
		if strings.HasPrefix(tt.name, "refusal") {
			lean.req.Header.Set(xAPIKey, "wrong-key-0000")
		}

		if tt.key != "" {
			lean.req.Header.Set(xAPIKey, tt.key)
		}

		var status int

		run := func() { status = lean.serve(tt.handler) }

		if tt.newKey {
			run = lean.withNewKeys(&status, tt.handler, tt.body)
		}

		// one processor, as AllocsPerRun measures it, so that the warm-up request fills the pools of the processor the
		// samples run on
		procs := runtime.GOMAXPROCS(1)

		run()

		got := steadyAllocs(run)

		runtime.GOMAXPROCS(procs)

		assert.Equal(t, tt.wantStatus, status, "%s: the answer of the path that is measured", tt.name)
		t.Logf("%-34s %v allocations per request", tt.name, got)

		want := tt.wantAllocs
		if raceBuild {
			want = tt.wantRaceAllocs
		}

		allocguard.Assert(t, fmt.Sprintf("%s (race build: %t)", tt.name, raceBuild), want, got)
	}
}

// tagOf is the tag of the answer to the request of a row.
func tagOf(t *testing.T, handler http.Handler, tt *hotBudget) string {
	t.Helper()

	lean := newLeanRequest(t, tt.method, tt.path, tt.body, "")
	require.Equal(t, http.StatusOK, lean.serve(handler), tt.name)

	tag := lean.sink.header.Get("ETag")
	require.NotEmpty(t, tag, tt.name)

	return tag
}

// poolFreeFlagsYAML is count flags without a query: a static one and one with a percentage rollout in turn.
func poolFreeFlagsYAML(count int) string {
	var out strings.Builder

	for i := range count {
		fmt.Fprintf(&out, "flag-%d:\n  trackEvents: false\n  variations:\n    A: true\n    B: false\n", i)

		if i%2 == 0 {
			out.WriteString("  defaultRule:\n    variation: A\n")

			continue
		}

		out.WriteString("  defaultRule:\n    percentage:\n      A: 50\n      B: 50\n")
	}

	return out.String()
}

// distinctKeys is how many different bodies a row of new keys cycles through: more than the runs of the measure, so
// that two requests in a row never carry the same key.
const distinctKeys = 512

// tierObject is the flags object and the flag set of the flags on the tier.
const tierObject = "tier-flags"

// pathSingleQuery is the single evaluation of the flag of the query rows.
const pathSingleQuery = "/ofrep/v1/evaluate/flags/flag-1"

// withNewKeys returns the function that sends the request with a different targeting key each time, and stores the
// status of the answer in status. The bodies are made here, before the measure, with a key of the same length each
// (the content length of the request stays true), and the function only points the request at the next one.
func (l *leanRequest) withNewKeys(status *int, handler http.Handler, body string) func() {
	bodies := make([][]byte, distinctKeys)

	for i := range bodies {
		bodies[i] = []byte(strings.Replace(body, "user-1", fmt.Sprintf("user-%06d", i), 1))
	}

	l.req.ContentLength = int64(len(bodies[0]))

	next := 0

	return func() {
		l.data = bodies[next]
		next = (next + 1) % distinctKeys
		*status = l.serve(handler)
	}
}

// tierFlagsYAML is count flags with a static one, one with a query and one with a percentage rollout in turn, and the
// query reads an attribute of the context, not the key: every key gets the same answer from it, so the rows that send
// a new key evaluate the same path as the rows that send the same key again.
func tierFlagsYAML(count int) string {
	var out strings.Builder

	for i := range count {
		fmt.Fprintf(&out, "flag-%d:\n  trackEvents: false\n  variations:\n    A: true\n    B: false\n", i)

		switch i % 3 {
		case 0:
			out.WriteString("  defaultRule:\n    variation: A\n")
		case 1:
			out.WriteString("  targeting:\n    - query: tier eq \"vip\"\n      variation: A\n")
			out.WriteString("  defaultRule:\n    variation: B\n")
		default:
			out.WriteString("  defaultRule:\n    percentage:\n      A: 50\n      B: 50\n")
		}
	}

	return out.String()
}

// addTierSet adds a flag set of count flags on the tier (see [tierFlagsYAML]) to a relay, for the API key otherKey.
func addTierSet(tb testing.TB, rig *v2, count int) {
	tb.Helper()

	rig.flags[tierObject] = []byte(tierFlagsYAML(count))
	rig.sets = append(
		rig.sets,
		controlplane.FlagSet{Name: tierObject, Sources: []string{tierObject}, APIKeys: []string{otherKey}},
	)
	rig.publish(tb)
	rig.poll(tb)
}
