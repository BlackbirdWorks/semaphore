package flagdef_test

import (
	"fmt"
	"runtime"
	"sync"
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
			name: "validation compiles the query of a JsonLogic rule and keeps it with the flag",
			run: func(t *testing.T, svc *flagdef.Service) {
				t.Helper()

				require.NoError(t, onOffFlag(queryRule("a", queryAgeAdult)).IsValid(svc))
			},
			wantStats: flagdef.Stats{QueriesCompiled: 1, ValidatedQueries: 1},
		},
		{
			name: "validation compiles and parses a nikunjy query once for two rules",
			run: func(t *testing.T, svc *flagdef.Service) {
				t.Helper()

				require.NoError(t, onOffFlag(queryRule("a", queryPlanPro), queryRule("b", queryPlanPro)).IsValid(svc))
			},
			wantStats: flagdef.Stats{QueriesCompiled: 1, QueriesParsed: 1, ValidatedQueries: 1, ParsedQueries: 1},
		},
		{
			name: "the evaluations of a validated flag compile nothing more",
			run: func(t *testing.T, svc *flagdef.Service) {
				t.Helper()

				flag := onOffFlag(queryRule("a", queryPlanPro))
				require.NoError(t, flag.IsValid(svc))
				require.Equal(
					t,
					flagdef.Stats{QueriesCompiled: 1, QueriesParsed: 1, ValidatedQueries: 1, ParsedQueries: 1},
					svc.Stats(),
				)

				evaluate(svc, flag, date)
				evaluate(svc, flag, date)
			},
			wantStats: flagdef.Stats{QueriesCompiled: 1, QueriesParsed: 1, ValidatedQueries: 1, ParsedQueries: 1},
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
			wantStats: flagdef.Stats{QueriesCompiled: 2, QueriesParsed: 1, ValidatedQueries: 2, ParsedQueries: 1},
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
		QueriesCompiled:  2,
		QueriesParsed:    2,
		ValidatedQueries: 2,
		ParsedQueries:    2,
		ScheduledFlags:   1,
	}, held)

	// a reload drops the flags: what only they used is released, the totals stay
	*loaded = nil

	require.Eventually(t, func() bool {
		runtime.GC()

		return svc.Stats() == flagdef.Stats{QueriesCompiled: 2, QueriesParsed: 2}
	}, 10*time.Second, time.Millisecond, "the entries of the dropped flags are released: %+v",
		svc.Stats())
}

func TestService_Stats_Nil(t *testing.T) {
	t.Parallel()

	var svc *flagdef.Service

	assert.Equal(t, flagdef.Stats{}, svc.Stats())
}

// A relay that reloads many times with queries that change must not grow: each reload replaces the only flag with
// one whose query is new, and after the dropped flags are collected the Service holds the current one and at most the
// one before.
func TestService_Stats_Reloads(t *testing.T) {
	t.Parallel()

	const reloads = 50

	tests := []struct {
		query func(round int) string
		name  string
	}{
		{name: "nikunjy queries", query: func(round int) string { return fmt.Sprintf(`plan eq "pro%d"`, round) }},
		{
			name:  "JsonLogic queries",
			query: func(round int) string { return fmt.Sprintf(`{"==": [{"var": "plan"}, "pro%d"]}`, round) },
		},
		{
			name: "nikunjy queries with a segment term",
			query: func(round int) string {
				return fmt.Sprintf(`plan eq "pro%d" and %s`, round, nikunjyInclude)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			date := clocktest.Instant()

			var loaded []*flagdef.InternalFlag

			for round := range reloads {
				flag := onOffFlag(queryRule("a", tt.query(round)))
				require.NoError(t, flag.IsValid(svc))
				evaluate(svc, flag, date)

				loaded = []*flagdef.InternalFlag{flag}
			}

			runtime.KeepAlive(loaded)

			const bound = 2

			var stats flagdef.Stats

			held := func() bool {
				runtime.GC()

				stats = svc.Stats()

				return stats.CompiledQueries+stats.ValidatedQueries <= bound && stats.ParsedQueries <= bound
			}

			require.Eventually(t, held, 10*time.Second, time.Millisecond, "the Service holds too much")
		})
	}
}

// evaluateBesideClose evaluates every flag for the rounds, and closes the service now and then.
func evaluateBesideClose(svc *flagdef.Service, flags []*flagdef.InternalFlag, at time.Time, worker, rounds int) {
	for round := range rounds {
		for i, flag := range flags {
			evaluate(svc, flag, at)

			if (i+round+worker)%len(flags) == 0 {
				svc.Close()
			}
		}
	}
}

// The numbers of Stats are exact: after evaluations that ran beside Close calls, what Stats counts is what is held.
// Evaluating every flag again compiles, parses or builds what Close dropped, so each number then is the number of
// flags.
func TestService_Stats_ExactAfterConcurrentClose(t *testing.T) {
	t.Parallel()

	const (
		flagCount = 24
		workers   = 4
		rounds    = 30
	)

	date := clocktest.Instant()

	tests := []struct {
		flag func(i int) *flagdef.InternalFlag
		want func(stats flagdef.Stats) int
		name string
	}{
		{
			name: "compiled JsonLogic queries",
			flag: func(i int) *flagdef.InternalFlag {
				return onOffFlag(queryRule("a", fmt.Sprintf(`{"==": [{"var": "plan"}, "pro%d"]}`, i)))
			},
			want: func(stats flagdef.Stats) int { return stats.CompiledQueries },
		},
		{
			name: "parsed nikunjy queries",
			flag: func(i int) *flagdef.InternalFlag {
				return onOffFlag(queryRule("a", fmt.Sprintf(`plan eq "pro%d"`, i)))
			},
			want: func(stats flagdef.Stats) int { return stats.ParsedQueries },
		},
		{
			name: "scheduled flags",
			flag: func(int) *flagdef.InternalFlag { return scheduledFlag(date) },
			want: func(stats flagdef.Stats) int { return stats.ScheduledFlags },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()
			flags := make([]*flagdef.InternalFlag, flagCount)

			for i := range flags {
				flags[i] = tt.flag(i)
			}

			var wg sync.WaitGroup

			for worker := range workers {
				wg.Go(func() { evaluateBesideClose(svc, flags, date.Add(3*time.Hour), worker, rounds) })
			}

			wg.Wait()

			for _, flag := range flags {
				evaluate(svc, flag, date.Add(3*time.Hour))
			}

			assert.Equal(t, flagCount, tt.want(svc.Stats()), "%+v", svc.Stats())
		})
	}
}

// A Service keeps the compiled query of the rules that it validated, and of no other: a flag that another Service
// validated holds a compiled query that this one does not keep.
func TestService_KeepsQueryOf(t *testing.T) {
	t.Parallel()

	ownFlag := func(svc *flagdef.Service) *flagdef.InternalFlag {
		flag := onOffFlag(queryRule("a", queryPlanPro))
		require.NoError(t, flag.IsValid(svc))

		return flag
	}

	validated := flagdef.NewService()
	t.Cleanup(validated.Close)

	flag := ownFlag(validated)
	rule := flag.GetRules()[0]

	unvalidated := onOffFlag(queryRule("a", queryPlanPro)).GetRules()[0]

	tests := []struct {
		svc  *flagdef.Service
		rule *flagdef.Rule
		name string
		want bool
	}{
		{name: "the service that validated the rule", svc: validated, rule: &rule, want: true},
		{name: "another service", svc: flagdef.NewService(), rule: &rule},
		{name: "a rule that was not validated", svc: validated, rule: &unvalidated},
		{name: "no rule", svc: validated},
		{name: "no service", rule: &rule},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.svc.KeepsQueryOf(tt.rule))
			// the service keeps a query for as long as the flag that holds its rules is reachable
			runtime.KeepAlive(flag)
		})
	}
}
