package flagdef_test

import (
	"math"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

const fieldCount = 12

// pools are shared by the generated flags, so that two flags can hold the very same pointer or map.
type pools struct {
	strs   []*string
	bools  []*bool
	floats []*float64
	pcts   []*map[string]float64
	times  []*flagspec.UTCTime
}

// oracleSame is the comparison of two flags before the typed helpers, every field with [reflect.DeepEqual].
func oracleSame(left, right *flagdef.InternalFlag, withRelaySettings bool) bool {
	if left == right {
		return true
	}

	if left == nil || right == nil {
		return false
	}

	return reflect.DeepEqual(left.Variations, right.Variations) &&
		oracleRules(left.Rules, right.Rules) &&
		reflect.DeepEqual(left.BucketingKey, right.BucketingKey) &&
		oracleRule(left.DefaultRule, right.DefaultRule) &&
		reflect.DeepEqual(left.Experimentation, right.Experimentation) &&
		oracleScheduled(left.Scheduled, right.Scheduled) &&
		oracleSettings(left, right) &&
		(!withRelaySettings || reflect.DeepEqual(left.SpanAttributes, right.SpanAttributes))
}

func oracleSettings(left, right *flagdef.InternalFlag) bool {
	return reflect.DeepEqual(left.TrackEvents, right.TrackEvents) &&
		reflect.DeepEqual(left.Disable, right.Disable) &&
		reflect.DeepEqual(left.Version, right.Version) &&
		reflect.DeepEqual(left.Metadata, right.Metadata)
}

func oracleRules(left, right *[]flagdef.Rule) bool {
	if left == nil || right == nil {
		return left == right
	}

	if len(*left) != len(*right) {
		return false
	}

	for i := range *left {
		if !oracleRule(&(*left)[i], &(*right)[i]) {
			return false
		}
	}

	return true
}

func oracleRule(left, right *flagdef.Rule) bool {
	if left == nil || right == nil {
		return left == right
	}

	return reflect.DeepEqual(left.Name, right.Name) &&
		reflect.DeepEqual(left.Query, right.Query) &&
		reflect.DeepEqual(left.VariationResult, right.VariationResult) &&
		reflect.DeepEqual(left.Percentages, right.Percentages) &&
		reflect.DeepEqual(left.ProgressiveRollout, right.ProgressiveRollout) &&
		reflect.DeepEqual(left.Disable, right.Disable) &&
		reflect.DeepEqual(left.OnError, right.OnError)
}

func oracleScheduled(left, right *[]flagdef.ScheduledStep) bool {
	if left == nil || right == nil {
		return left == right
	}

	if len(*left) != len(*right) {
		return false
	}

	for i := range *left {
		one, other := &(*left)[i], &(*right)[i]
		if !reflect.DeepEqual(one.Date, other.Date) || !oracleSame(&one.InternalFlag, &other.InternalFlag, true) {
			return false
		}
	}

	return true
}

func newPools() *pools {
	pool := &pools{}
	start := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)

	for _, s := range []string{"", "a", "b", "on"} {
		pool.strs = append(pool.strs, new(s), new(s))
	}

	pool.strs = append(pool.strs, nil)
	pool.bools = []*bool{nil, new(true), new(true), new(false), new(false)}
	pool.floats = []*float64{nil, new(0.0), new(0.0), new(50.0), new(math.NaN()), new(math.NaN()), new(math.Inf(1))}
	nan := map[string]float64{"a": math.NaN()}
	pool.pcts = []*map[string]float64{
		nil, new(map[string]float64(nil)), new(map[string]float64{}), new(map[string]float64{}),
		{"a": 1}, {"a": 1}, {"a": 1, "b": 2}, {"a": 2}, &nan, {"a": math.NaN()},
	}
	pool.times = []*flagspec.UTCTime{
		nil, flagspec.UTCPtr(start), flagspec.UTCPtr(start), flagspec.UTCPtr(start.Add(time.Hour)),
		flagspec.UTCPtr(start.In(time.FixedZone("x", 3600))),
	}

	return pool
}

func (pool *pools) rule(rng *rand.Rand) *flagdef.Rule {
	if rng.IntN(5) == 0 {
		return nil
	}

	rule := &flagdef.Rule{
		Name:            pool.strs[rng.IntN(len(pool.strs))],
		Query:           pool.strs[rng.IntN(len(pool.strs))],
		VariationResult: pool.strs[rng.IntN(len(pool.strs))],
		Percentages:     pool.pcts[rng.IntN(len(pool.pcts))],
		Disable:         pool.bools[rng.IntN(len(pool.bools))],
		OnError:         pool.strs[rng.IntN(len(pool.strs))],
	}

	switch rng.IntN(4) {
	case 0:
		rule.ProgressiveRollout = &flagdef.ProgressiveRollout{}
	case 1:
		rule.ProgressiveRollout = &flagdef.ProgressiveRollout{Initial: pool.step(rng), End: pool.step(rng)}
	case 2:
		rule.ProgressiveRollout = &flagdef.ProgressiveRollout{End: pool.step(rng)}
	}

	return rule
}

func (pool *pools) step(rng *rand.Rand) *flagdef.ProgressiveRolloutStep {
	if rng.IntN(4) == 0 {
		return nil
	}

	return &flagdef.ProgressiveRolloutStep{
		Variation:  pool.strs[rng.IntN(len(pool.strs))],
		Percentage: pool.floats[rng.IntN(len(pool.floats))],
		Date:       pool.times[rng.IntN(len(pool.times))],
	}
}

func (pool *pools) rules(rng *rand.Rand) *[]flagdef.Rule {
	switch rng.IntN(5) {
	case 0:
		return nil
	case 1:
		return new([]flagdef.Rule(nil))
	case 2:
		return &[]flagdef.Rule{}
	}

	list := make([]flagdef.Rule, 1+rng.IntN(2))
	for i := range list {
		if r := pool.rule(rng); r != nil {
			list[i] = *r
		}
	}

	return &list
}

// flag builds a flag where every field comes from its own random stream: equal seeds make equal flags.
func (pool *pools) flag(seeds *[fieldCount]uint64, depth int) *flagdef.InternalFlag {
	rngs := make([]*rand.Rand, fieldCount)
	for i, seed := range seeds {
		rngs[i] = rand.New(rand.NewPCG(seed, uint64(i)))
	}

	flag := &flagdef.InternalFlag{
		Rules:        pool.rules(rngs[0]),
		BucketingKey: pool.strs[rngs[1].IntN(len(pool.strs))],
		DefaultRule:  pool.rule(rngs[2]),
		TrackEvents:  pool.bools[rngs[3].IntN(len(pool.bools))],
		Disable:      pool.bools[rngs[4].IntN(len(pool.bools))],
		Version:      pool.strs[rngs[5].IntN(len(pool.strs))],
	}

	pool.fill(flag, rngs)

	if depth == 0 && rngs[10].IntN(2) == 0 {
		steps := make([]flagdef.ScheduledStep, rngs[10].IntN(3))
		for i := range steps {
			inner := [fieldCount]uint64{}
			for k := range inner {
				inner[k] = rngs[11].Uint64() % 3
			}

			steps[i] = flagdef.ScheduledStep{
				InternalFlag: *pool.flag(&inner, 1),
				Date:         pool.times[rngs[11].IntN(len(pool.times))],
			}
		}

		flag.Scheduled = &steps
		if rngs[10].IntN(3) == 0 {
			flag.Scheduled = new([]flagdef.ScheduledStep(nil))
		}
	}

	return flag
}

// fill sets the fields of the flag that are not plain pointers: the maps of any, the dates and the span attributes.
func (pool *pools) fill(flag *flagdef.InternalFlag, rngs []*rand.Rand) {
	switch rngs[6].IntN(4) {
	case 0:
		flag.Variations = new(map[string]*any(nil))
	case 1:
		flag.Variations = &map[string]*any{"on": new(any(true)), "n": new(any(math.NaN()))}
	case 2:
		flag.Variations = &map[string]*any{"on": new(any(true)), "n": new(any(1))}
	}

	switch rngs[7].IntN(4) {
	case 0:
		flag.Metadata = &map[string]any{}
	case 1:
		flag.Metadata = &map[string]any{"k": []any{1, "x"}}
	case 2:
		flag.Metadata = &map[string]any{"k": []any{1, "y"}}
	}

	switch rngs[8].IntN(3) {
	case 0:
		flag.Experimentation = &flagdef.ExperimentationRollout{Start: pool.times[rngs[8].IntN(len(pool.times))]}
	case 1:
		flag.Experimentation = &flagdef.ExperimentationRollout{}
	}

	switch rngs[9].IntN(3) {
	case 0:
		flag.SpanAttributes = &spanattr.AttributeLists{RequestHeaders: []string{"h"}}
	case 1:
		flag.SpanAttributes = &spanattr.AttributeLists{}
	}
}

func TestSameDefinitionMatchesDeepEqualOracle(t *testing.T) {
	t.Parallel()

	gen := newPools()
	rng := rand.New(rand.NewPCG(7, 11))
	equal := 0

	for pair := range 20000 {
		var seedsA, seedsB [fieldCount]uint64

		for i := range seedsA {
			seedsA[i] = rng.Uint64() % 4
		}

		seedsB = seedsA

		switch pair % 3 { // equal seeds, one field from another seed, every field from another seed
		case 1:
			seedsB[rng.IntN(fieldCount)] = rng.Uint64() % 4
		case 2:
			for i := range seedsB {
				seedsB[i] = rng.Uint64() % 4
			}
		}

		left, right := gen.flag(&seedsA, 0), gen.flag(&seedsB, 0)

		want := oracleSame(left, right, true)
		if want {
			equal++
		}

		assert.Equal(t, want, left.SameDefinition(right), "pair %d SameDefinition", pair)
		assert.Equal(t, oracleSame(left, right, false), left.SameForClients(right), "pair %d SameForClients", pair)
	}

	assert.Greater(t, equal, 1000, "the generator makes enough equal pairs for the test to mean something")
}
