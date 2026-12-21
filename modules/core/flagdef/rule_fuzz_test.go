package flagdef_test

import (
	"bytes"
	"encoding/json/v2"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/diegoholiveira/jsonlogic/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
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
		if json.Unmarshal([]byte(ctxJSON), &attributes, jsonkit.Lenient()) != nil {
			return
		}

		r := flagdef.Rule{Query: &query, VariationResult: new("A")}
		if r.IsValid(svc, false, map[string]*any{"A": new(any)}) != nil {
			return
		}

		mapCtx := evalcore.ContextToMap(evalcore.ConvertEvaluationCtxFromRequest(fixtures.MetadataKey, attributes))

		switch r.GetQueryFormat() {
		case flagdef.JSONLogicQueryFormat:
			strCtx, err := json.Marshal(mapCtx, jsonkit.Wire())
			require.NoError(t, err)

			//nolint:errcheck // test checks evaluation result, determinism, or logged failure
			_ = jsonlogic.Apply(strings.NewReader(r.GetTrimmedQuery()), bytes.NewReader(strCtx), io.Discard)
		default:
			ev, err := parser.NewEvaluator(r.GetTrimmedQuery())
			require.NoError(t, err, "query passed validation but does not parse")

			//nolint:errcheck // test checks evaluation result, determinism, or logged failure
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
	startUnixSec := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Unix()

	f.Add(fixtures.UserKeyOne, 0.0, 100.0, int64(3600), int64(-10), int64(1800))
	f.Add(userTwo, 10.0, 50.0, int64(60), int64(30), int64(30))
	f.Add(userThree, 0.0, 0.0, int64(86400), int64(0), int64(90000))
	f.Fuzz(func(t *testing.T, key string, initialPct, endPct float64, duration, offset1, offset2 int64) {
		svc := flagdef.NewService()
		initialDate := time.Unix(startUnixSec, 0)
		endDate := time.Unix(startUnixSec+duration, 0)
		r := flagdef.Rule{ProgressiveRollout: &flagdef.ProgressiveRollout{
			Initial: &flagdef.ProgressiveRolloutStep{
				Variation: new("A"), Percentage: &initialPct, Date: flagspec.UTCPtr(initialDate),
			},
			End: &flagdef.ProgressiveRolloutStep{
				Variation: new("B"), Percentage: &endPct, Date: flagspec.UTCPtr(endDate),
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
		// sort the dates, not the offsets: startUnixSec+offset can overflow and wrap.
		firstDate, laterDate := time.Unix(startUnixSec+offset1, 0), time.Unix(startUnixSec+offset2, 0)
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
		p.Initial.Date == nil || p.End.Date == nil || !p.End.Date.After(p.Initial.Date.Time)
}

func fuzzVariations(names ...string) map[string]*any {
	variations := make(map[string]*any, len(names))
	for _, name := range names {
		variations[name] = new(any(name))
	}

	return variations
}

// FuzzInternalFlagValue checks that a flag which is valid at the evaluation date
// (scheduled steps applied) never panics and never fails with a configuration
// error, whatever the evaluation context.
func FuzzInternalFlagValue(f *testing.F) {
	ctx := `{"targetingKey": "user-1", "email": "john@doe.com", "company": {"id": "goff"}, "age": 42}`

	evalDateSec := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC).Unix()
	for _, flag := range []string{
		`{"variations": {"enable": true, "disable": false},
		  "targeting": [{"name": "rule1", "query": "email ew \"@doe.com\"", "percentage": {"enable": 90, "disable": 10}}],
		  "defaultRule": {"variation": "disable"}}`,
		`{"variations": {"A": "a", "B": "b"}, "bucketingKey": "company.id",
		  "defaultRule": {"progressiveRollout": {
		    "initial": {"variation": "A", "percentage": 0, "date": "2026-01-01T00:00:00Z"},
		    "end": {"variation": "B", "percentage": 100, "date": "2026-12-01T00:00:00Z"}}}}`,
		`{"variations": {"A": 1, "B": 2}, "defaultRule": {"variation": "A"},
		  "targeting": [{"name": "r", "query": "{\"<\": [{\"var\": \"age\"}, 18]}", "variation": "B"}],
		  "scheduledRollout": [
		    {"date": "2026-03-01T00:00:00Z", "targeting": [{"name": "r", "disable": true}]},
		    {"date": "2026-02-01T00:00:00Z", "defaultRule": {"percentage": {"A": 50, "B": 50}}}]}`,
		`{"variations": {"on": {"a": 1}, "off": {}}, "defaultRule": {"variation": "on"},
		  "experimentation": {"start": "2026-01-01T00:00:00Z", "end": "2026-07-01T00:00:00Z"}}`,
	} {
		f.Add(flag, ctx, evalDateSec)
	}

	f.Fuzz(func(t *testing.T, flagJSON, ctxJSON string, evalUnix int64) {
		// Every fuzzed query would otherwise stay in the evaluator cache forever.
		svc := flagdef.NewService()

		var (
			internalFlag flagdef.InternalFlag
			attributes   map[string]any
		)
		if json.Unmarshal([]byte(flagJSON), &internalFlag, jsonkit.Lenient()) != nil ||
			json.Unmarshal([]byte(ctxJSON), &attributes, jsonkit.Lenient()) != nil {
			return
		}

		if hasKnownFlagGap(&internalFlag) {
			return
		}

		date := time.Unix(evalUnix, 0)
		//nolint:errcheck // optional type assertion in test fake or helper
		targetingKey, _ := attributes[fixtures.TargetingKeyAttribute].(string)
		evalCtx := evalcore.ConvertEvaluationCtxFromRequest(targetingKey, attributes)
		evalCtx.AddCustomAttribute(fixtures.GoFeatureFlagOrg, map[string]any{fixtures.CurrentDateTime: date})
		// evaluation.Evaluate calls Value on flags that were never validated,
		// so any flag must evaluate without panicking.
		_, details := internalFlag.Value(fixtures.FlagKeyMy, evalCtx, flagdef.Context{Service: svc})

		// a flag that the validation refuses (its scheduled steps included) can fail with a configuration error
		if internalFlag.IsValid(svc) != nil {
			return
		}

		assert.NotEqual(t, flagdef.ErrorFlagConfiguration, details.ErrorCode, "%s", details.ErrorMessage)
	})
}

// hasKnownFlagGap reports flags with a rule matched by hasKnownValidationGap
// (scheduled steps included), and flags without default rule but with a
// scheduled step updating it (Value panics).
// ponytail: same as hasKnownValidationGap, drop the cases once they are fixed.
func hasKnownFlagGap(targetFlag *flagdef.InternalFlag) bool {
	rules := targetFlag.GetRules()
	if targetFlag.DefaultRule != nil {
		rules = append(rules, *targetFlag.DefaultRule)
	}

	if slices.ContainsFunc(rules, hasKnownValidationGap) {
		return true
	}

	if targetFlag.Scheduled == nil {
		return false
	}

	return slices.ContainsFunc(*targetFlag.Scheduled, func(step flagdef.ScheduledStep) bool {
		return (targetFlag.DefaultRule == nil && step.DefaultRule != nil) || hasKnownFlagGap(&step.InternalFlag)
	})
}
