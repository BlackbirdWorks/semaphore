package corehttp_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// assertValueAllocationsBudget pins the allocations of the evaluation handlers for each kind of value to the figure
// that they are measured at: the figure is exact, so a rise (more work on the hot path) and a fall (a gain to keep)
// both fail, and the row is set to the new figure on purpose. The figure is the one of the handler: the request is
// built once and sent again. It is called by [TestHotPath_AllocationsBudget], which is not parallel:
// AllocsPerRun counts the allocations of the parallel tests too.
func assertValueAllocationsBudget(t *testing.T) {
	t.Helper()

	const flagBody = `{"context":{"targetingKey":"user-1","tier":"vip"}}`

	const evalBody = `{"evaluationContext":{"key":"user-1","custom":{"tier":"vip"}},"defaultValue":false}`

	kinds := valueKinds()
	single := newValueRoutes(t, 10, kinds["object-2KiB"])
	bulk := newValueRoutes(t, 100, kinds["object-2KiB"])
	arrays := newValueRoutes(t, 100, kinds["array"])
	scalars := newValueRoutes(t, 100, kinds["boolean"])

	// every request is one that is built once and sent again, so the figure is the one of the handler
	ofrepSingle := func(routes *valueRoutes) func() {
		lean := newLeanRequest(t, http.MethodPost, "/ofrep/v1/evaluate/flags/flag-0", flagBody, "")
		lean.req.SetPathValue("flagKey", "flag-0")

		return func() { require.NoError(t, routes.ofrep.Evaluate(lean.prepare())) }
	}
	v1Single := func(routes *valueRoutes) func() {
		lean := newLeanRequest(t, http.MethodPost, "/v1/feature/flag-0/eval", evalBody, "")
		lean.req.SetPathValue("flagKey", "flag-0")

		return func() { require.NoError(t, routes.eval.Handler(lean.prepare())) }
	}
	ofrepBulk := func(routes *valueRoutes) func() {
		lean := newLeanRequest(t, http.MethodPost, "/ofrep/v1/evaluate/flags", flagBody, "")

		return func() {
			require.NoError(t, routes.ofrep.BulkEvaluate(lean.prepare()))
			assert.Equal(t, http.StatusOK, lean.sink.status)
		}
	}
	allFlags := func(routes *valueRoutes) func() {
		lean := newLeanRequest(t, http.MethodPost, "/v1/allflags",
			`{"evaluationContext":{"key":"user-1","custom":{"tier":"vip"}}}`, "")

		return func() { require.NoError(t, routes.all.Handler(lean.prepare())) }
	}

	tests := []struct {
		run func()
		// wantAllocs is the exact figure, wantRaceAllocs the one of a build with the race detector (which counts more).
		name           string
		wantAllocs     float64
		wantRaceAllocs float64
	}{
		{
			name: "OFREP single, object of 2 KiB", run: ofrepSingle(single),
			wantAllocs: 26, wantRaceAllocs: 26,
		},
		{
			name: "version 1 single, object of 2 KiB", run: v1Single(single),
			wantAllocs: 19, wantRaceAllocs: 19,
		},
		{
			name: "OFREP bulk of 100 objects of 2 KiB", run: ofrepBulk(bulk),
			wantAllocs: 23, wantRaceAllocs: 24,
		},
		{
			name: "version 1 all flags of 100 objects of 2 KiB", run: allFlags(bulk),
			wantAllocs: 32, wantRaceAllocs: 32,
		},
		{
			name: "OFREP bulk of 100 arrays", run: ofrepBulk(arrays),
			wantAllocs: 23, wantRaceAllocs: 24,
		},
		{
			name: "OFREP single, boolean", run: ofrepSingle(scalars),
			wantAllocs: 26, wantRaceAllocs: 26,
		},
		{
			name: "version 1 single, boolean", run: v1Single(scalars),
			wantAllocs: 20, wantRaceAllocs: 20,
		},
		{
			name: "OFREP bulk of 100 booleans", run: ofrepBulk(scalars),
			wantAllocs: 123, wantRaceAllocs: 124,
		},
		{
			name: "version 1 all flags of 100 booleans", run: allFlags(scalars),
			wantAllocs: 233, wantRaceAllocs: 233,
		},
		{
			name: "version 1 all flags of 100 arrays", run: allFlags(arrays),
			wantAllocs: 32, wantRaceAllocs: 32,
		},
	}

	for _, tt := range tests {
		tt.run()

		got := steadyAllocs(tt.run)

		want := tt.wantAllocs
		if raceBuild {
			want = tt.wantRaceAllocs
		}

		require.Positive(t, got, "%s: the measure sees the allocations", tt.name)
		assert.InDelta(t, want, got, 0, "%s: allocations per request (race build: %t)", tt.name, raceBuild)
		t.Logf("%-46s %v allocations per request", tt.name, got)
	}
}
