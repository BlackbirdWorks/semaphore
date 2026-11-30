package corehttp_test

import (
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/events"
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
// number of allocations of one request, and it is exact: it is measured the way that makes it deterministic (the least
// of 100 single requests with the garbage collector off, so a goroutine of the runtime that allocates meanwhile never
// adds to it, and no collection empties the pools).
//
// What the least of 100 can hide: an allocation that a request makes only now and then (one in more than 100
// requests, or only when a pool is empty, a cache is cold or a buffer has to grow). The figure is the cost of a request
// that finds everything in place, which is the steady state of the relay and the cost that a regression moves. A cost
// that is paid once is not a per request cost and the guard does not see it either.
//
// A row that fails says one of two things.
//   - The figure rose: the change allocates more on a hot path. Remove the allocation. If it is needed, say why in the
//     pull request, and set the new figure here, in the row and in the race row.
//   - The figure fell: an optimisation worked. Lower the figure, so that the gain is kept.
//
// To read the figures of every row after a change, run
// `go test -run TestHotPaths_AllocationsBudget -v ./cmd/relayproxy/corehttp`: it prints them (the race figures with
// -race). The test is not parallel on purpose (t.Chdir forbids it, and AllocsPerRun counts the allocations of the
// parallel tests too).
func TestHotPaths_AllocationsBudget(t *testing.T) {
	t.Chdir(t.TempDir())

	// The rows that evaluate a query send one user over and over: the map of a query context keeps the box of the last key
	// it was filled from (see flagdef.queryMap), so a query evaluation of the same user allocates one less than the
	// first evaluation of a new user does.
	//
	// The flag sets have no query: the engine takes the maps of its query contexts from a sync.Pool, which the race
	// detector empties at random (one put in four), so a request that evaluates a query allocates one more or less from
	// one run to the next under -race. The one row with a query is a single evaluation (its own flag set), where the
	// least of many runs is the figure without a miss.
	small := newV2With(t, &v2Options{flags: poolFreeFlagsYAML(100)})
	large := newV2With(t, &v2Options{flags: poolFreeFlagsYAML(1000)})
	querying := newV2With(t, &v2Options{flags: loadtest.ManyFlagsYAML(3)})
	querying100 := newV2With(t, &v2Options{flags: loadtest.ManyFlagsYAML(100)})
	collecting := buildV2(t, &v2Options{flags: loadtest.ManyFlagsYAML(10)},
		func(string, exporter.Config, *slog.Logger) events.EventManager { return sinkManager{} })
	chain, _ := small.chain(t)

	collectBody := func(count int) string {
		return `{"meta":{},"events":[` + strings.TrimSuffix(strings.Repeat(hotEventFormat+",", count), ",") + `]}`
	}

	tests := []hotBudget{
		{name: "OFREP single, no rule", handler: small.handler, method: http.MethodPost, wantStatus: http.StatusOK,
			path: "/ofrep/v1/evaluate/flags/flag-0", body: hotContextBody, wantAllocs: 41, wantRaceAllocs: 41},
		{name: "OFREP single, query", handler: querying.handler, method: http.MethodPost, wantStatus: http.StatusOK,
			path: "/ofrep/v1/evaluate/flags/flag-1", body: hotContextBody, wantAllocs: 42, wantRaceAllocs: 42},
		{
			name:           "OFREP single, percentage",
			handler:        querying.handler,
			method:         http.MethodPost,
			wantStatus:     http.StatusOK,
			path:           "/ofrep/v1/evaluate/flags/flag-2",
			body:           hotContextBody,
			wantAllocs:     41,
			wantRaceAllocs: 41,
		},
		{name: "OFREP bulk, 100 flags", handler: small.handler, method: http.MethodPost, wantStatus: http.StatusOK,
			path: pathBulk, body: hotContextBody, wantAllocs: 136, wantRaceAllocs: 137},
		{name: "OFREP bulk, 1000 flags", handler: large.handler, method: http.MethodPost, wantStatus: http.StatusOK,
			path: pathBulk, body: hotContextBody, wantAllocs: 1036, wantRaceAllocs: 1037},
		{
			name:           "OFREP bulk 304, 1000 flags",
			handler:        large.handler,
			method:         http.MethodPost,
			path:           pathBulk,
			body:           hotContextBody,
			ifNoneMatch:    true,
			wantStatus:     http.StatusNotModified,
			wantAllocs:     29,
			wantRaceAllocs: 29,
		},
		{name: "OFREP bulk, 100 flags, a third with a query", handler: querying100.handler, method: http.MethodPost,
			path: pathBulk, body: hotContextBody, wantStatus: http.StatusOK, wantAllocs: 137, noRace: true},
		{name: "version 1 all flags, 100 flags, a third with a query", handler: querying100.handler,
			method: http.MethodPost, path: pathAllFlags, body: hotAllBody, wantStatus: http.StatusOK, wantAllocs: 247,
			noRace: true},
		{name: "version 1 single", handler: small.handler, method: http.MethodPost, wantStatus: http.StatusOK,
			path: "/v1/feature/flag-0/eval", body: hotEvalBody, wantAllocs: 35, wantRaceAllocs: 35},
		{name: "version 1 all flags, 100 flags", handler: small.handler, method: http.MethodPost,
			path: pathAllFlags, body: hotAllBody, wantStatus: http.StatusOK, wantAllocs: 246, wantRaceAllocs: 246},
		{name: "version 1 all flags, 1000 flags", handler: large.handler, method: http.MethodPost,
			path: pathAllFlags, body: hotAllBody, wantStatus: http.StatusOK, wantAllocs: 2057, wantRaceAllocs: 2057},
		{name: "flag change", handler: large.handler, method: http.MethodGet, path: pathChange,
			wantStatus: http.StatusOK, wantAllocs: 28, wantRaceAllocs: 28},
		{name: "flag change 304", handler: large.handler, method: http.MethodGet, path: pathChange,
			ifNoneMatch: true, wantStatus: http.StatusNotModified, wantAllocs: 29, wantRaceAllocs: 29},
		{name: "flag configuration, 1 flag", handler: large.handler, method: http.MethodPost, path: pathConfig,
			body: `{"flags":["flag-0"]}`, wantStatus: http.StatusOK, wantAllocs: 38, wantRaceAllocs: 38},
		{name: "flag configuration, 1000 flags", handler: large.handler, method: http.MethodPost, path: pathConfig,
			body: `{}`, wantStatus: http.StatusOK, wantAllocs: 37, wantRaceAllocs: 37},
		{name: "flag configuration 304", handler: large.handler, method: http.MethodPost, path: pathConfig,
			body: `{}`, ifNoneMatch: true, wantStatus: http.StatusNotModified, wantAllocs: 36, wantRaceAllocs: 36},
		{name: "collector, 1 event", handler: collecting.handler, method: http.MethodPost, path: pathCollector,
			body: collectBody(1), wantStatus: http.StatusOK, wantAllocs: 169, wantRaceAllocs: 169},
		{name: "collector, 100 events", handler: collecting.handler, method: http.MethodPost, path: pathCollector,
			body: collectBody(100), wantStatus: http.StatusOK, wantAllocs: 13237, wantRaceAllocs: 13237},
		{name: "refusal, wrong key", handler: chain, method: http.MethodPost, path: pathBulk,
			body: hotContextBody, wantStatus: http.StatusUnauthorized, wantAllocs: 14, wantRaceAllocs: 14},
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

		var status int

		run := func() { status = lean.serve(tt.handler) }

		run()

		got := steadyAllocs(run)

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
