package flagdef_test

import (
	"bytes"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/diegoholiveira/jsonlogic/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/rules/parser"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	varKeyAbc = `{"==": [{"var": "key"}, "abc"]}`
	userTwo   = "user-2"
	userThree = "user-3"
)

// FuzzEvaluateRule checks that a query accepted by the rule validation never
// panics in the query engines. evaluateRule hides such panics behind a recover
// (the rule silently does not match), so this calls the engines the same way
// evaluateRule does, but without the recover.
func FuzzEvaluateRule(f *testing.F) {
	ctx := `{"key": "abc", "version": "1.0.0", "age": 42, "company": {"name": "goff"}, "tags": ["a", "b"]}`
	for _, query := range []string{
		keyEqAbc,
		`key eq "test" and version gt 1.0.0`,
		`version gt 1.0.0-10`,
		`(age gt 10 or company.name eq "goff") and not (key in ["x", "y"])`,
		`tags co "a"`,
		varKeyAbc,
		`{"in": [{"var": "key"}, ["abcdef", "1234"]]}`,
		`{"cat": ["t", "r", "u", "e"]}`,
		`{"and": [{">": [{"var": "age"}, 18]}, {"==": [{"var": "company.name"}, "goff"]}]}`,
	} {
		f.Add(query, ctx)
	}

	f.Fuzz(func(t *testing.T, query, ctxJSON string) {
		// Every fuzzed query would otherwise stay in the evaluator cache forever.
		svc := flagdef.NewService()

		var attributes map[string]any
		if json.Unmarshal([]byte(ctxJSON), &attributes) != nil {
			return
		}

		r := flagdef.Rule{Query: &query, VariationResult: new("A")}
		if r.IsValid(svc, false, map[string]*any{"A": new(any)}) != nil {
			return
		}

		mapCtx := evalcore.ContextToMap(evalcore.ConvertEvaluationCtxFromRequest(fixtures.MetadataKey, attributes))

		switch r.GetQueryFormat() {
		case flagdef.JSONLogicQueryFormat:
			strCtx, err := json.Marshal(mapCtx)
			require.NoError(t, err)

			_ = jsonlogic.Apply(strings.NewReader(r.GetTrimmedQuery()), bytes.NewReader(strCtx), io.Discard)
		default:
			ev, err := parser.NewEvaluator(r.GetTrimmedQuery())
			require.NoError(t, err, "query passed validation but does not parse")

			_, _ = ev.Process(mapCtx)
		}
	})
}

// FuzzPercentageRollout checks that a percentage rule accepted by the
// validation always serves one of its variations, and never one with a
// non-positive share.
func FuzzPercentageRollout(f *testing.F) {
	f.Add(fixtures.UserKeyOne, fixtures.FlagKeyMy, 10.0, 80.0, 10.0)
	f.Add(userTwo, fixtures.FlagKeyMy, 100.0, 0.0, 0.0)
	f.Add("", "", 33.3, 33.3, 33.4)
	f.Add(userThree, "other-flag", 0.5, 0.25, 0.25)
	f.Fuzz(func(t *testing.T, key, flagName string, pA, pB, pC float64) {
		svc := flagdef.NewService()
		percentages := map[string]float64{"A": pA, "B": pB, "C": pC}

		r := flagdef.Rule{Percentages: &percentages}
		if hasKnownValidationGap(r) || r.IsValid(svc, true, fuzzVariations("A", "B", "C")) != nil {
			return
		}

		got, err := r.EvaluatePercentageRollout(key, flagName)
		require.NoError(t, err, "percentages: %v", percentages)
		require.Contains(t, percentages, got)
		assert.Positive(t, percentages[got], "served a variation with no share: %v", percentages)
	})
}

// FuzzProgressiveRollout checks that a progressive rollout accepted by the
// validation always serves the initial or the end variation, and that a user
// who received the end variation keeps it as time goes on.
func FuzzProgressiveRollout(f *testing.F) {
	// Only the offsets from the initial date matter, so the initial date is fixed.
	startUnix := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Unix()

	f.Add(fixtures.UserKeyOne, 0.0, 100.0, int64(3600), int64(-10), int64(1800))
	f.Add(userTwo, 10.0, 50.0, int64(60), int64(30), int64(30))
	f.Add(userThree, 0.0, 0.0, int64(86400), int64(0), int64(90000))
	f.Fuzz(func(t *testing.T, key string, initialPct, endPct float64, duration, offset1, offset2 int64) {
		svc := flagdef.NewService()
		initialDate := time.Unix(startUnix, 0)
		endDate := time.Unix(startUnix+duration, 0)
		r := flagdef.Rule{ProgressiveRollout: &flagdef.ProgressiveRollout{
			Initial: &flagdef.ProgressiveRolloutStep{
				Variation: new("A"), Percentage: &initialPct, Date: &initialDate,
			},
			End: &flagdef.ProgressiveRolloutStep{
				Variation: new("B"), Percentage: &endPct, Date: &endDate,
			},
		}}
		missingEnd := flagdef.Rule{
			ProgressiveRollout: &flagdef.ProgressiveRollout{Initial: r.ProgressiveRollout.Initial},
		}
		require.Error(t, missingEnd.IsValid(svc, true, fuzzVariations("A", "B")), "missing end step must be rejected")

		missingInitial := flagdef.Rule{ProgressiveRollout: &flagdef.ProgressiveRollout{End: r.ProgressiveRollout.End}}
		require.Error(
			t,
			missingInitial.IsValid(svc, true, fuzzVariations("A", "B")),
			"missing initial step must be rejected",
		)

		if hasKnownValidationGap(r) || r.IsValid(svc, true, fuzzVariations("A", "B")) != nil {
			return
		}
		// sort the dates, not the offsets: startUnix+offset can overflow and wrap.
		firstDate, laterDate := time.Unix(startUnix+offset1, 0), time.Unix(startUnix+offset2, 0)
		if laterDate.Before(firstDate) {
			firstDate, laterDate = laterDate, firstDate
		}

		first, err := r.EvaluateProgressiveRollout(key, fixtures.FlagKeyMy, firstDate)
		require.NoError(t, err)
		later, err := r.EvaluateProgressiveRollout(key, fixtures.FlagKeyMy, laterDate)
		require.NoError(t, err)
		require.Contains(t, []string{"A", "B"}, first)

		if first == "B" {
			assert.Equal(t, "B", later, "user went back to the initial variation")
		}
	})
}

// hasKnownValidationGap reports rules that the validation wrongly accepts today,
// and that are then served wrongly or fail for every user:
//   - a percentage rule with a sum too small to bucket anyone,
//   - a progressive rollout with a missing date or an end date not after the initial
//     date (every evaluation fails with "missing params").
//
// ponytail: skips known gaps so the fuzzers keep looking for new ones, drop it
// once the validation rejects these rules.
func hasKnownValidationGap(r flagdef.Rule) bool {
	return (r.Percentages != nil && hasInvalidPercentages(r.GetPercentages())) ||
		(r.ProgressiveRollout != nil && hasInvalidProgressiveRollout(*r.ProgressiveRollout))
}

func hasInvalidPercentages(percentages map[string]float64) bool {
	sum := 0.0
	for _, p := range percentages {
		sum += p
	}

	return sum*flagdef.PercentageMultiplier < 1
}

func hasInvalidProgressiveRollout(p flagdef.ProgressiveRollout) bool {
	// missing steps are rejected by IsValid, they are only checked here to avoid a nil dereference.
	return p.Initial == nil || p.End == nil ||
		p.Initial.Date == nil || p.End.Date == nil || !p.End.Date.After(*p.Initial.Date)
}

func fuzzVariations(names ...string) map[string]*any {
	variations := make(map[string]*any, len(names))
	for _, name := range names {
		variations[name] = new(any(name))
	}

	return variations
}
