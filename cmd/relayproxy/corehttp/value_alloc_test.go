package corehttp_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestValueEncoding_AllocationsBudget pins the allocations of the evaluation endpoints for object and array values to
// what they were before the stored encodings (the figures of the main branch at the time; the stored encodings only
// remove allocations, so a rise fails the test). It is not parallel on purpose: AllocsPerRun counts the allocations
// of the parallel tests too.
//
//nolint:paralleltest // AllocsPerRun counts allocations from concurrent tests across the process
func TestValueEncoding_AllocationsBudget(t *testing.T) {
	const flagBody = `{"context":{"targetingKey":"user-1","tier":"vip"}}`

	const evalBody = `{"evaluationContext":{"key":"user-1","custom":{"tier":"vip"}},"defaultValue":false}`

	kinds := valueKinds()
	single := newValueRoutes(t, 10, kinds["object-2KiB"])
	bulk := newValueRoutes(t, 100, kinds["object-2KiB"])
	arrays := newValueRoutes(t, 100, kinds["array"])

	ofrepSingle := func() {
		req := valueRequest(t, "/ofrep/v1/evaluate/flags/flag-0", flagBody)
		req.SetPathValue("flagKey", "flag-0")
		require.NoError(t, single.ofrep.Evaluate(httptest.NewRecorder(), req))
	}
	v1Single := func() {
		req := valueRequest(t, "/v1/feature/flag-0/eval", evalBody)
		req.SetPathValue("flagKey", "flag-0")
		require.NoError(t, single.eval.Handler(httptest.NewRecorder(), req))
	}
	ofrepBulk := func(routes *valueRoutes) func() {
		return func() {
			rec := httptest.NewRecorder()
			require.NoError(t, routes.ofrep.BulkEvaluate(rec, valueRequest(t, "/ofrep/v1/evaluate/flags", flagBody)))
			assert.Equal(t, http.StatusOK, rec.Code)
		}
	}
	allFlags := func(routes *valueRoutes) func() {
		return func() {
			require.NoError(t, routes.all.Handler(httptest.NewRecorder(),
				valueRequest(t, "/v1/allflags", `{"evaluationContext":{"key":"user-1","custom":{"tier":"vip"}}}`)))
		}
	}

	tests := []struct {
		run func()
		// wantAllocs is the budget, wantRaceAllocs the one of a build with the race detector (which counts more).
		name           string
		wantAllocs     float64
		wantRaceAllocs float64
	}{
		{name: "OFREP single, object of 2 KiB", run: ofrepSingle, wantAllocs: 51, wantRaceAllocs: 61},
		{name: "version 1 single, object of 2 KiB", run: v1Single, wantAllocs: 44, wantRaceAllocs: 55},
		{name: "OFREP bulk of 100 objects of 2 KiB", run: ofrepBulk(bulk), wantAllocs: 151, wantRaceAllocs: 220},
		{
			name:           "version 1 all flags of 100 objects of 2 KiB",
			run:            allFlags(bulk),
			wantAllocs:     257,
			wantRaceAllocs: 341,
		},
		{name: "OFREP bulk of 100 arrays", run: ofrepBulk(arrays), wantAllocs: 551, wantRaceAllocs: 562},
		{name: "version 1 all flags of 100 arrays", run: allFlags(arrays), wantAllocs: 657, wantRaceAllocs: 674},
	}

	for _, tt := range tests {
		tt.run()

		got := testing.AllocsPerRun(50, tt.run)

		want := tt.wantAllocs
		if raceBuild {
			want = tt.wantRaceAllocs
		}

		require.Positive(t, got, "%s: the measure sees the allocations", tt.name)
		assert.LessOrEqual(t, got, want, "%s: allocations per request", tt.name)
	}
}
