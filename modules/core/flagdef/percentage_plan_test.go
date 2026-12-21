package flagdef_test

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const planFlagName = "plan-flag"

const (
	planUserOne   = "user-1"
	planEmpty     = "empty"
	planProgress  = "progressive"
	planVariantsN = 6
)

var errOracleNoVariation = errors.New("impossible to find the variation")

// oracleVariation is the percentage rollout as it was computed from the percentages on every evaluation, before the
// plan: kept here as the reference the plan must agree with.
func oracleVariation(percentage map[string]float64, key string) (string, error) {
	var buf [16]string

	names := buf[:0]
	for k := range percentage {
		names = append(names, k)
	}

	slices.Sort(names)

	sum := float64(0)
	for _, name := range slices.Backward(names) {
		sum += percentage[name]
	}

	hash := evalcore.BuildHash(planFlagName, key, uint32(sum*flagdef.PercentageMultiplier))

	start := float64(0)
	last := ""

	for _, name := range slices.Backward(names) {
		pct := percentage[name]

		end := start + (pct * flagdef.PercentageMultiplier)
		if uint32(start) <= hash && uint32(end) > hash {
			return name, nil
		}

		if pct > 0 {
			last = name
		}

		start = end
	}

	if last != "" {
		return last, nil
	}

	return "", errOracleNoVariation
}

// oracleIsDynamic is Rule.IsDynamic as it was written before the short-circuit.
func oracleIsDynamic(r *flagdef.Rule) bool {
	hasPercentage100 := false

	for _, percentage := range r.GetPercentages() {
		if percentage == 100 {
			hasPercentage100 = true

			break
		}
	}

	return r.ProgressiveRollout != nil ||
		(r.Percentages != nil && len(r.GetPercentages()) > 0 && !hasPercentage100)
}

// planVariationNames are the variations that the random percentages share out.
func planVariationNames() []string { return []string{"A", "B", "C", "D", "E", "F"} }

// randomPercentages draws a set of percentages, with the edge values that move a bucket bound.
func randomPercentages(rng *rand.Rand) map[string]float64 {
	edges := []float64{
		0, 0, 100, 50, 33.333333, 33.34, 0.1, 0.2, 0.01, 1e-9, 99.99999, 12.5, 25, 66.67, 0.3, 7.77,
		math.SmallestNonzeroFloat64, 1e-300, 142.857142857, 1000,
	}

	count := rng.IntN(planVariantsN) + 1
	out := make(map[string]float64, count)

	for _, name := range planVariationNames()[:count] {
		switch rng.IntN(3) {
		case 0:
			out[name] = edges[rng.IntN(len(edges))]
		case 1:
			out[name] = rng.Float64() * 100
		default:
			out[name] = float64(rng.IntN(101))
		}
	}

	return out
}

func percentageKeys(rng *rand.Rand) []string {
	return []string{
		planUserOne, fixtures.UserKeyOne, fmt.Sprintf("u-%d", rng.Uint32()), strconv.FormatUint(rng.Uint64(), 16),
		"3f1c1a52-8a5e-4c1e-9d0a-2b7f6c2e9a10",
	}
}

func planVariations() map[string]*any {
	variations := map[string]*any{}
	for _, name := range planVariationNames() {
		variations[name] = new(any(name))
	}

	return variations
}

// withPlanVariations sets the variations of the random percentages on the flag.
func withPlanVariations(flg *flagdef.InternalFlag) *flagdef.InternalFlag {
	variations := planVariations()
	flg.Variations = &variations

	return flg
}

// The plan gives the variation that the computation from the percentages gives, for 20,000 random sets (sums below
// and above 100, zero buckets, one bucket, float edge values) and for several bucketing keys each, with and without
// the validation of the flag that builds the plan.
func TestPercentagePlan_SameAsComputingFromThePercentages(t *testing.T) {
	t.Parallel()

	const sets = 20000

	rng := rand.New(rand.NewPCG(609, 2026))
	svc := flagdef.NewService()
	valid := 0

	for range sets {
		percentages := randomPercentages(rng)
		keys := percentageKeys(rng)

		flg := withPlanVariations(&flagdef.InternalFlag{DefaultRule: &flagdef.Rule{Percentages: &percentages}})
		planned := flg.IsValid(svc) == nil

		if planned {
			valid++
		}

		// the same rule that was not validated has no plan: it must agree too
		bare := flagdef.Rule{Percentages: &percentages}

		for _, key := range keys {
			want, wantErr := oracleVariation(percentages, key)

			for _, rule := range []*flagdef.Rule{&bare, flg.DefaultRule} {
				got, err := rule.EvaluatePercentageRollout(key, planFlagName)
				if wantErr != nil {
					require.Error(t, err, "%v key %q", percentages, key)

					continue
				}

				require.NoError(t, err, "%v key %q", percentages, key)
				require.Equal(t, want, got, "%v key %q (validated: %v)", percentages, key, planned)
			}
		}

		assert.Equal(t, oracleIsDynamic(&bare), bare.IsDynamic(), "%v", percentages)
	}

	assert.Greater(t, valid, sets/4, "enough of the random sets are valid flags")
}

func TestPercentagePlan_EmptyAndSingleBucket(t *testing.T) {
	t.Parallel()

	tests := []struct {
		percentages map[string]float64
		name        string
	}{
		{name: planEmpty, percentages: map[string]float64{}},
		{name: "one bucket", percentages: map[string]float64{"A": 100}},
		{name: "one bucket below 100", percentages: map[string]float64{"A": 37.5}},
		{name: "one zero bucket", percentages: map[string]float64{"A": 0}},
		{name: "zero buckets beside one", percentages: map[string]float64{"A": 0, "B": 100, "C": 0}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rule := flagdef.Rule{Percentages: &tt.percentages}

			for _, key := range []string{"k1", "k2", "k3", "k4", "k5"} {
				want, wantErr := oracleVariation(tt.percentages, key)
				got, err := rule.EvaluatePercentageRollout(key, planFlagName)

				if wantErr != nil {
					require.Error(t, err)

					continue
				}

				require.NoError(t, err)
				assert.Equal(t, want, got)
			}

			assert.Equal(t, oracleIsDynamic(&rule), rule.IsDynamic())
		})
	}
}

func TestRule_IsDynamic_ShortCircuits(t *testing.T) {
	t.Parallel()

	progressive := &flagdef.ProgressiveRollout{}
	empty := map[string]float64{}
	half := map[string]float64{"A": 50, "B": 50}
	full := map[string]float64{"A": 100, "B": 0}

	tests := []struct {
		rule flagdef.Rule
		name string
	}{
		{name: "fixed variation", rule: flagdef.Rule{VariationResult: new("A")}},
		{name: planProgress, rule: flagdef.Rule{ProgressiveRollout: progressive}},
		{name: "progressive with percentages", rule: flagdef.Rule{ProgressiveRollout: progressive, Percentages: &half}},
		{name: "empty percentages", rule: flagdef.Rule{Percentages: &empty}},
		{name: "split", rule: flagdef.Rule{Percentages: &half}},
		{name: "everybody", rule: flagdef.Rule{Percentages: &full}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, oracleIsDynamic(&tt.rule), tt.rule.IsDynamic())
		})
	}
}

// A plan belongs to the percentages it was built from: a rule whose percentages are replaced (what a reload, a
// merge or a scheduled step does) is evaluated with the new ones, never with the plan of the old ones.
func TestPercentagePlan_NotReusedAfterPercentagesChange(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	rng := rand.New(rand.NewPCG(7, 11))

	for range 300 {
		first, second := randomPercentages(rng), randomPercentages(rng)
		flg := withPlanVariations(&flagdef.InternalFlag{DefaultRule: &flagdef.Rule{Percentages: &first}})

		if flg.IsValid(svc) != nil {
			continue
		}

		rule := flg.DefaultRule

		// replaced by a new map
		replaced := second
		rule.Percentages = &replaced

		// the way a scheduled step merges: the rule is copied, the merged map is edited and gets a new address
		merged := flagdef.Rule{Percentages: &first}
		merged.MergeRules(flagdef.Rule{Percentages: &second})

		for _, key := range percentageKeys(rng) {
			want, wantErr := oracleVariation(second, key)
			got, err := rule.EvaluatePercentageRollout(key, planFlagName)

			if wantErr != nil {
				require.Error(t, err)

				continue
			}

			require.NoError(t, err)
			require.Equal(t, want, got, "replaced: %v then %v", first, second)

			wantMerged, mergedErr := oracleVariation(*merged.Percentages, key)
			gotMerged, err := merged.EvaluatePercentageRollout(key, planFlagName)

			if mergedErr != nil {
				require.Error(t, err)

				continue
			}

			require.NoError(t, err)
			require.Equal(t, wantMerged, gotMerged, "merged: %v then %v", first, second)
		}
	}
}

// A scheduled step that replaces the percentages gets its own plan: every stage answers as the computation from its
// own percentages does, on one flag loaded once.
func TestPercentagePlan_ScheduledStepsFollowTheirPercentages(t *testing.T) {
	t.Parallel()

	base := clocktest.Instant()
	svc := flagdef.NewService()
	rng := rand.New(rand.NewPCG(31, 41))
	checked := 0

	for range 400 {
		stages := [3]map[string]float64{}

		for i := range stages {
			stages[i] = randomPercentages(rng)
			// a step must name every variation, so that the merge replaces the whole set
			for _, name := range planVariationNames() {
				if _, ok := stages[i][name]; !ok {
					stages[i][name] = 0
				}
			}

			if stages[i]["A"]+stages[i]["B"]+stages[i]["C"]+stages[i]["D"]+stages[i]["E"]+stages[i]["F"] <= 0 ||
				stages[i]["A"]+stages[i]["B"]+stages[i]["C"]+stages[i]["D"]+stages[i]["E"]+stages[i]["F"] > 1e6 {
				stages[i]["A"] = 100
			}
		}

		flg := stagedFlag(base, func(stage int) flagdef.Rule {
			return flagdef.Rule{Percentages: &stages[stage-1]}
		})
		withPlanVariations(flg)

		for _, due := range []int{3, 1, 2, 3, 1} {
			for _, key := range percentageKeys(rng) {
				ctx := atDate(ffcontext.NewEvaluationContext(key), base.Add(time.Duration(due)*time.Hour+time.Minute))
				_, details := flg.Value(planFlagName, ctx, flagdef.Context{Service: svc})

				want, err := oracleVariation(stages[due-1], key)
				require.NoError(t, err)
				require.Equal(t, want, details.Variant, "due %d %v key %q", due, stages[due-1], key)

				checked++
			}
		}
	}

	assert.Equal(t, 400*5*5, checked)
}

// A plan is built when the flag is validated, before it is shared: sixteen goroutines evaluating the same rules and
// the same scheduled flag write nothing (the race detector runs this).
func TestPercentagePlan_ConcurrentEvaluationIsRaceFree(t *testing.T) {
	t.Parallel()

	const workers = 16

	svc := flagdef.NewService()
	half := map[string]float64{"A": 50, "B": 30, "C": 20}
	other := map[string]float64{"A": 10, "B": 90}
	base := clocktest.Instant()

	flg := withPlanVariations(&flagdef.InternalFlag{
		Rules:       &[]flagdef.Rule{{Name: new("r"), Query: new(`group eq "x"`), Percentages: &other}},
		DefaultRule: &flagdef.Rule{Percentages: &half},
	})
	require.NoError(t, flg.IsValid(svc))

	scheduled := stagedFlag(base, func(int) flagdef.Rule { return flagdef.Rule{Percentages: &other} })
	withPlanVariations(scheduled)
	require.NoError(t, scheduled.IsValid(svc))

	var wg sync.WaitGroup

	for worker := range workers {
		wg.Go(func() {
			for i := range 200 {
				key := fmt.Sprintf("user-%d-%d", worker, i)
				ctx := atDate(
					ffcontext.NewEvaluationContextBuilder(key).AddCustom("group", "x").Build(),
					base.Add(2*time.Hour+time.Minute),
				)

				_, details := flg.Value(planFlagName, ctx, flagdef.Context{Service: svc})
				//nolint:errcheck // test checks evaluation result, determinism, or logged failure
				want, _ := oracleVariation(other, key)
				assert.Equal(t, want, details.Variant)

				_, details = scheduled.Value(planFlagName, ctx, flagdef.Context{Service: svc})
				assert.Equal(t, want, details.Variant)

				//nolint:errcheck // test checks evaluation result, determinism, or logged failure
				_, _ = flg.DefaultRule.EvaluatePercentageRollout(key, planFlagName)
				_ = flg.DefaultRule.IsDynamic()
			}
		})
	}

	wg.Wait()
}

// The plan is derived data: two flags that say the same are the same definition whether or not one of them was
// validated (and so planned).
func TestSameDefinition_IgnoresThePercentagePlan(t *testing.T) {
	t.Parallel()

	newFlag := func() *flagdef.InternalFlag {
		percentages := map[string]float64{"A": 70, "B": 30}

		return withPlanVariations(&flagdef.InternalFlag{
			DefaultRule: &flagdef.Rule{Percentages: &percentages},
			Scheduled: &[]flagdef.ScheduledStep{{
				Date:  flagspec.UTCPtr(clocktest.Instant()),
				Rules: &[]flagdef.Rule{{Name: new("s"), Percentages: &map[string]float64{"A": 1, "B": 99}}},
			}},
		})
	}

	planned, bare := newFlag(), newFlag()
	require.NoError(t, planned.IsValid(flagdef.NewService()))

	assert.True(t, planned.SameDefinition(bare))
	assert.True(t, bare.SameDefinition(planned))

	changed := newFlag()
	(*changed.DefaultRule.Percentages)["A"] = 71

	assert.False(t, planned.SameDefinition(changed))
}

// A flag that was published is validated again while readers copy and evaluate it (a reload shares the rules of the
// loaded flag): the validation must not write a plan that is current (the race detector runs this).
func TestPercentagePlan_ValidatingAgainWritesNothing(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	half := map[string]float64{"A": 50, "B": 50}
	flg := withPlanVariations(&flagdef.InternalFlag{
		Rules:       &[]flagdef.Rule{{Name: new("r"), Query: new(`group eq "x"`), VariationResult: new("A")}},
		DefaultRule: &flagdef.Rule{Percentages: &half},
	})
	require.NoError(t, flg.IsValid(svc))

	var (
		wg   sync.WaitGroup
		stop = make(chan struct{})
	)

	for worker := range 4 {
		wg.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}

				_ = flg.DeepCopy()
				//nolint:errcheck // test checks evaluation result, determinism, or logged failure
				_, _ = flg.DefaultRule.EvaluatePercentageRollout(fmt.Sprintf("u-%d-%d", worker, i), planFlagName)
			}
		})
	}

	for range 50 {
		require.NoError(t, flg.IsValid(svc))
	}

	close(stop)
	wg.Wait()
}
