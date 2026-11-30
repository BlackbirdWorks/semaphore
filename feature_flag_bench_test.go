//go:build bench

package ffclient_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	ffclient "github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/ffcontext"
	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	sdkDefault = "sdkDefault"
	// benchUsers is the number of distinct users that the benchmarks cycle through: a power of two, so that the index
	// is a mask.
	benchUsers = 1024
)

// newFixtureClient starts a client on the benchmark fixture, closed when the benchmark ends. It fails the
// benchmark on error so that it never runs against an empty flag set.
func newFixtureClient(b *testing.B) *ffclient.GoFeatureFlag {
	b.Helper()

	client, err := ffclient.New(&ffclient.Config{
		PollingInterval: 1 * time.Second,
		Retriever:       &fileretriever.Retriever{Path: "testdata/benchmark/flag-config.yaml"},
	})
	require.NoError(b, err)
	b.Cleanup(client.Close)

	return client
}

// fixtureUsers are the evaluation contexts of benchUsers distinct users, built before the timer starts: the benchmarks
// measure the evaluation, not the formatting of a user key and the building of a context.
func fixtureUsers() []ffcontext.Context {
	users := make([]ffcontext.Context, benchUsers)
	for i := range users {
		users[i] = ffcontext.NewEvaluationContext(fmt.Sprintf(fixtures.UserKeyFormat, i))
	}

	return users
}

// benchVariation runs one evaluation per iteration on the fixture client, for the users in turn. The error of every
// call is checked, so the evaluation cannot be dropped, and the allocations are reported.
func benchVariation(b *testing.B, call func(*ffclient.GoFeatureFlag, ffcontext.Context) error) {
	b.Helper()

	client := newFixtureClient(b)
	users := fixtureUsers()

	b.ReportAllocs()

	for i := 0; b.Loop(); i++ {
		err := call(client, users[i&(benchUsers-1)])
		if err != nil {
			require.NoError(b, err)
		}
	}
}

func BenchmarkAllFlags(b *testing.B) {
	client := newFixtureClient(b)
	users := fixtureUsers()
	state := client.AllFlagsState(users[0])
	require.True(b, state.IsValid(), "expected a valid flag state")
	require.Len(b, state.GetFlags(), 42, "expected 42 flags")

	b.ReportAllocs()

	for i := 0; b.Loop(); i++ {
		state = client.AllFlagsState(users[i&(benchUsers-1)])
	}

	require.Len(b, state.GetFlags(), 42, "expected 42 flags")
}

func BenchmarkBoolVar_NoRule100(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.BoolVariation("bool-no-rule-100", user, false)

		return err
	})
}

func BenchmarkBoolVar_NoRule0(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.BoolVariation("bool-no-rule-0", user, false)

		return err
	})
}

func BenchmarkBoolVar_NoRule50(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.BoolVariation("bool-no-rule-50", user, false)

		return err
	})
}

func BenchmarkBoolVar_Rule(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.BoolVariation("bool-rule", user, false)

		return err
	})
}

func BenchmarkBoolVar_RuleComplex(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.BoolVariation("bool-rule-complex", user, false)

		return err
	})
}

func BenchmarkBoolVar_RolloutProgressive(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.BoolVariation("bool-rollout-progressive", user, false)

		return err
	})
}

func BenchmarkBoolVar_RolloutScheduled(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.BoolVariation("bool-rollout-scheduled", user, false)

		return err
	})
}

func BenchmarkStringVar_NoRule100(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.StringVariation("string-no-rule-100", user, fixtures.LogLevelError)

		return err
	})
}

func BenchmarkStringVar_NoRule0(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.StringVariation("string-no-rule-0", user, fixtures.LogLevelError)

		return err
	})
}

func BenchmarkStringVar_NoRule50(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.StringVariation("string-no-rule-50", user, fixtures.LogLevelError)

		return err
	})
}

func BenchmarkStringVar_Rule(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.StringVariation("string-rule", user, fixtures.LogLevelError)

		return err
	})
}

func BenchmarkStringVar_RuleComplex(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.StringVariation("string-rule-complex", user, fixtures.LogLevelError)

		return err
	})
}

func BenchmarkStringVar_RolloutProgressive(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.StringVariation("string-rollout-progressive", user, fixtures.LogLevelError)

		return err
	})
}

func BenchmarkStringVar_RolloutScheduled(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.StringVariation("string-rollout-scheduled", user, fixtures.LogLevelError)

		return err
	})
}

func BenchmarkIntVar_NoRule100(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.IntVariation("int-no-rule-100", user, 4)

		return err
	})
}

func BenchmarkIntVar_NoRule0(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.IntVariation("int-no-rule-0", user, 4)

		return err
	})
}

func BenchmarkIntVar_NoRule50(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.IntVariation("int-no-rule-50", user, 4)

		return err
	})
}

func BenchmarkIntVar_Rule(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.IntVariation("int-rule", user, 4)

		return err
	})
}

func BenchmarkIntVar_RuleComplex(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.IntVariation("int-rule-complex", user, 4)

		return err
	})
}

func BenchmarkIntVar_RolloutProgressive(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.IntVariation("int-rollout-progressive", user, 4)

		return err
	})
}

func BenchmarkIntVar_RolloutScheduled(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.IntVariation("int-rollout-scheduled", user, 4)

		return err
	})
}

func BenchmarkFloat64Var_NoRule100(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.Float64Variation("float64-no-rule-100", user, 4.0)

		return err
	})
}

func BenchmarkFloat64Var_NoRule0(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.Float64Variation("float64-no-rule-0", user, 4.0)

		return err
	})
}

func BenchmarkFloat64Var_NoRule50(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.Float64Variation("float64-no-rule-50", user, 4.0)

		return err
	})
}

func BenchmarkFloat64Var_Rule(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.Float64Variation("float64-rule", user, 4.0)

		return err
	})
}

func BenchmarkFloat64Var_RuleComplex(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.Float64Variation("float64-rule-complex", user, 4.0)

		return err
	})
}

func BenchmarkFloat64Var_RolloutProgressive(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.Float64Variation("float64-rollout-progressive", user, 4.0)

		return err
	})
}

func BenchmarkFloat64Var_RolloutScheduled(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.Float64Variation("float64-rollout-scheduled", user, 4.0)

		return err
	})
}

func BenchmarkJSONVar_NoRule100(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.JSONVariation("json-no-rule-100", user, map[string]any{sdkDefault: fixtures.FlagsetDefault})

		return err
	})
}

func BenchmarkJSONVar_NoRule0(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.JSONVariation("json-no-rule-0", user, map[string]any{sdkDefault: fixtures.FlagsetDefault})

		return err
	})
}

func BenchmarkJSONVar_NoRule50(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.JSONVariation("json-no-rule-50", user, map[string]any{sdkDefault: fixtures.FlagsetDefault})

		return err
	})
}

func BenchmarkJSONVar_Rule(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.JSONVariation("json-rule", user, map[string]any{sdkDefault: fixtures.FlagsetDefault})

		return err
	})
}

func BenchmarkJSONVar_RuleComplex(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.JSONVariation("json-rule-complex", user, map[string]any{sdkDefault: fixtures.FlagsetDefault})

		return err
	})
}

func BenchmarkJSONVar_RolloutProgressive(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.JSONVariation(
			"json-rollout-progressive",
			user,
			map[string]any{sdkDefault: fixtures.FlagsetDefault},
		)

		return err
	})
}

func BenchmarkJSONVar_RolloutScheduled(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.JSONVariation(
			"json-rollout-scheduled",
			user,
			map[string]any{sdkDefault: fixtures.FlagsetDefault},
		)

		return err
	})
}

func BenchmarkJSONArrayVar_NoRule100(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.JSONArrayVariation("jsonArr-no-rule-100", user, []any{sdkDefault, fixtures.FlagsetDefault})

		return err
	})
}

func BenchmarkJSONArrayVar_NoRule0(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.JSONArrayVariation("jsonArr-no-rule-0", user, []any{sdkDefault, fixtures.FlagsetDefault})

		return err
	})
}

func BenchmarkJSONArrayVar_NoRule50(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.JSONArrayVariation("jsonArr-no-rule-50", user, []any{sdkDefault, fixtures.FlagsetDefault})

		return err
	})
}

func BenchmarkJSONArrayVar_Rule(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.JSONArrayVariation("jsonArr-rule", user, []any{sdkDefault, fixtures.FlagsetDefault})

		return err
	})
}

func BenchmarkJSONArrayVar_RuleComplex(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.JSONArrayVariation("jsonArr-rule-complex", user, []any{sdkDefault, fixtures.FlagsetDefault})

		return err
	})
}

func BenchmarkJSONArrayVar_RolloutProgressive(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.JSONArrayVariation(
			"jsonArr-rollout-progressive",
			user,
			[]any{sdkDefault, fixtures.FlagsetDefault},
		)

		return err
	})
}

func BenchmarkJSONArrayVar_RolloutScheduled(b *testing.B) {
	benchVariation(b, func(client *ffclient.GoFeatureFlag, user ffcontext.Context) error {
		_, err := client.JSONArrayVariation(
			"jsonArr-rollout-scheduled",
			user,
			[]any{sdkDefault, fixtures.FlagsetDefault},
		)

		return err
	})
}
