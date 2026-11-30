package flagdef_test

import (
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

const (
	queryPlanPro  = `plan eq "pro"`
	queryPlanFree = `plan eq "free"`
	queryAgeAdult = `{">=": [{"var": "age"}, 18]}`
	statsKey      = "stats-key"
)

// evaluate evaluates the flag once, as the engine does for a flag that is loaded (validated or not).
func evaluate(svc *flagdef.Service, flag *flagdef.InternalFlag, date time.Time) {
	ctx := atDate(ffcontext.NewEvaluationContext(statsKey), date)
	ctx.AddCustomAttribute("plan", planPro)

	flag.Value(statsKey, ctx, flagdef.Context{Service: svc})
}

func TestService_Stats(t *testing.T) {
	t.Parallel()

	date := clocktest.Instant()

	// the same query in two rules of one flag, and in a rule of another flag
	shared := func() []*flagdef.InternalFlag {
		return []*flagdef.InternalFlag{
			onOffFlag(queryRule("a", queryPlanPro), queryRule("b", queryPlanPro)),
			onOffFlag(queryRule("c", queryPlanPro)),
		}
	}

	tests := []struct {
		run       func(t *testing.T, svc *flagdef.Service)
		name      string
		wantStats flagdef.Stats
	}{
		{
			name: "a new service holds nothing",
			run:  func(*testing.T, *flagdef.Service) {},
		},
		{
			name: "a query is compiled once however often it is evaluated",
			run: func(_ *testing.T, svc *flagdef.Service) {
				flag := onOffFlag(queryRule("a", queryPlanPro))
				for range 5 {
					evaluate(svc, flag, date)
				}
			},
			wantStats: flagdef.Stats{QueriesCompiled: 1, CompiledQueries: 1, QueriesParsed: 1, ParsedQueries: 1},
		},
		{
			name: "a query used by two rules of two flags is compiled once",
			run: func(_ *testing.T, svc *flagdef.Service) {
				for _, flag := range shared() {
					evaluate(svc, flag, date)
				}
			},
			wantStats: flagdef.Stats{QueriesCompiled: 1, CompiledQueries: 1, QueriesParsed: 1, ParsedQueries: 1},
		},
		{
			name: "two queries in two formats are compiled once each",
			run: func(_ *testing.T, svc *flagdef.Service) {
				flag := onOffFlag(
					queryRule("a", queryPlanFree), queryRule("b", queryAgeAdult), queryRule("c", queryPlanFree),
				)
				evaluate(svc, flag, date)
				evaluate(svc, flag, date)
			},
			wantStats: flagdef.Stats{QueriesCompiled: 2, CompiledQueries: 2, QueriesParsed: 1, ParsedQueries: 1},
		},
		{
			name: "a rule that is not reached is not compiled",
			run: func(_ *testing.T, svc *flagdef.Service) {
				// the first rule matches (plan is pro), so the evaluation stops before the second
				evaluate(svc, onOffFlag(queryRule("a", queryPlanPro), queryRule("b", queryPlanFree)), date)
			},
			wantStats: flagdef.Stats{QueriesCompiled: 1, CompiledQueries: 1, QueriesParsed: 1, ParsedQueries: 1},
		},
		{
			name: "validation holds no compiled query of a rule without segments",
			run: func(t *testing.T, svc *flagdef.Service) {
				t.Helper()

				require.NoError(t, onOffFlag(queryRule("a", queryAgeAdult)).IsValid(svc))
			},
		},
		{
			name: "validation holds no compiled query of a nikunjy rule, only its parsed form",
			run: func(t *testing.T, svc *flagdef.Service) {
				t.Helper()

				require.NoError(t, onOffFlag(queryRule("a", queryPlanPro), queryRule("b", queryPlanPro)).IsValid(svc))
			},
			wantStats: flagdef.Stats{QueriesParsed: 1, ParsedQueries: 1},
		},
		{
			name: "validation parses a nikunjy query but compiles nothing, the evaluations compile it once",
			run: func(t *testing.T, svc *flagdef.Service) {
				t.Helper()

				flag := onOffFlag(queryRule("a", queryPlanPro))
				require.NoError(t, flag.IsValid(svc))
				require.Equal(t, flagdef.Stats{QueriesParsed: 1, ParsedQueries: 1}, svc.Stats())

				evaluate(svc, flag, date)
				evaluate(svc, flag, date)
			},
			wantStats: flagdef.Stats{QueriesCompiled: 1, CompiledQueries: 1, QueriesParsed: 1, ParsedQueries: 1},
		},
		{
			name: "a nikunjy query that is not validated is compiled and parsed once",
			run: func(_ *testing.T, svc *flagdef.Service) {
				for range 3 {
					evaluate(svc, onOffFlag(queryRule("a", queryPlanPro)), date)
				}
			},
			wantStats: flagdef.Stats{QueriesCompiled: 1, CompiledQueries: 1, QueriesParsed: 1, ParsedQueries: 1},
		},
		{
			name: "validation keeps the compiled form of a query with segments, for the evaluations",
			run: func(t *testing.T, svc *flagdef.Service) {
				t.Helper()

				flag := onOffFlag(queryRule("a", nikunjyInclude), queryRule("b", jsonInclude))
				require.NoError(t, flag.IsValid(svc))
				evaluate(svc, flag, date)
			},
			wantStats: flagdef.Stats{QueriesParsed: 1, ParsedQueries: 1, SegmentQueries: 2},
		},
		{
			name: "a flag with a scheduled rollout is built once for each number of due steps",
			run: func(_ *testing.T, svc *flagdef.Service) {
				flag := scheduledFlag(date)
				for _, offset := range []time.Duration{0, 0, 90 * time.Minute, 3 * time.Hour, 3 * time.Hour} {
					evaluate(svc, flag, date.Add(offset))
				}
			},
			wantStats: flagdef.Stats{ScheduledFlags: 1},
		},
		{
			name: "Close empties what is held and keeps the totals",
			run: func(_ *testing.T, svc *flagdef.Service) {
				evaluate(svc, onOffFlag(queryRule("a", queryPlanPro)), date)
				evaluate(svc, scheduledFlag(date), date)
				svc.Close()
			},
			wantStats: flagdef.Stats{QueriesCompiled: 1, QueriesParsed: 1},
		},
		{
			name: "the service recompiles what Close released",
			run: func(_ *testing.T, svc *flagdef.Service) {
				flag := onOffFlag(queryRule("a", queryPlanPro))
				evaluate(svc, flag, date)
				svc.Close()
				evaluate(svc, flag, date)
			},
			wantStats: flagdef.Stats{QueriesCompiled: 2, CompiledQueries: 1, QueriesParsed: 2, ParsedQueries: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()

			tt.run(t, svc)

			assert.Equal(t, tt.wantStats, svc.Stats())
		})
	}
}

func TestService_Stats_Release(t *testing.T) {
	t.Parallel()

	date := clocktest.Instant()

	// a loaded flag: validated, its queries and its scheduled flag are held while the flag is reachable
	load := func(t *testing.T, svc *flagdef.Service) *[]*flagdef.InternalFlag {
		t.Helper()

		flags := []*flagdef.InternalFlag{
			onOffFlag(queryRule("a", queryPlanPro), queryRule("b", nikunjyInclude)),
			scheduledFlag(date),
		}
		for _, flag := range flags {
			require.NoError(t, flag.IsValid(svc))
			evaluate(svc, flag, date.Add(3*time.Hour))
		}

		return &flags
	}

	svc := flagdef.NewService()
	loaded := load(t, svc)

	held := svc.Stats()

	assert.Equal(t, flagdef.Stats{
		QueriesCompiled: 1,
		QueriesParsed:   2,
		CompiledQueries: 1,
		SegmentQueries:  1,
		ParsedQueries:   2,
		ScheduledFlags:  1,
	}, held)

	// a reload drops the flags: what only they used is released, the totals stay
	*loaded = nil

	require.Eventually(t, func() bool {
		runtime.GC()

		return svc.Stats() == flagdef.Stats{QueriesCompiled: 1, QueriesParsed: 2, CompiledQueries: 1}
	}, 10*time.Second, time.Millisecond, "the entries of the dropped flags are released, the compiled ones stay: %+v",
		svc.Stats())
}

func TestService_Stats_Nil(t *testing.T) {
	t.Parallel()

	var svc *flagdef.Service

	assert.Equal(t, flagdef.Stats{}, svc.Stats())
}
