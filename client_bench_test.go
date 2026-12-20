//go:build bench

package semaphore_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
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
func newFixtureClient(b *testing.B) *semaphore.Client {
	b.Helper()

	client, err := semaphore.New(&semaphore.Config{
		PollingInterval:                 1 * time.Second,
		Retriever:                       &fileretriever.Retriever{Path: "testdata/benchmark/flag-config.yaml"},
		LeveledLogger:                   nil,
		Name:                            nil,
		EvaluationContextEnrichment:     nil,
		Segments:                        nil,
		SegmentProvider:                 nil,
		PersistentFlagConfigurationFile: "",
		FileFormat:                      "",
		Environment:                     "",
		Notifiers:                       nil,
		DataExporters:                   nil,
		Retrievers:                      nil,
		DataExporter: semaphore.DataExporter{
			Exporter:          nil,
			ExporterEventType: "",
			FlushInterval:     0,
			MaxEventInMemory:  0,
			MaxQueuedEvents:   0,
		},
		EventQueueSize:             0,
		ExporterCleanQueueInterval: 0,
		StartWithRetrieverError:    false,
		Offline:                    false,
		DisableNotifierOnInit:      false,
		EnablePollingJitter:        false,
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
func benchVariation(b *testing.B, call func(*semaphore.Client, ffcontext.Context) error) {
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
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.BoolVariation("bool-no-rule-100", user, false)
		if err != nil {
			return fmt.Errorf("bool variation: %w", err)
		}

		return nil
	})
}

func BenchmarkBoolVar_NoRule0(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.BoolVariation("bool-no-rule-0", user, false)
		if err != nil {
			return fmt.Errorf("bool variation: %w", err)
		}

		return nil
	})
}

func BenchmarkBoolVar_NoRule50(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.BoolVariation("bool-no-rule-50", user, false)
		if err != nil {
			return fmt.Errorf("bool variation: %w", err)
		}

		return nil
	})
}

func BenchmarkBoolVar_Rule(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.BoolVariation("bool-rule", user, false)
		if err != nil {
			return fmt.Errorf("bool variation: %w", err)
		}

		return nil
	})
}

func BenchmarkBoolVar_RuleComplex(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.BoolVariation("bool-rule-complex", user, false)
		if err != nil {
			return fmt.Errorf("bool variation: %w", err)
		}

		return nil
	})
}

func BenchmarkBoolVar_RolloutProgressive(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.BoolVariation("bool-rollout-progressive", user, false)
		if err != nil {
			return fmt.Errorf("bool variation: %w", err)
		}

		return nil
	})
}

func BenchmarkBoolVar_RolloutScheduled(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.BoolVariation("bool-rollout-scheduled", user, false)
		if err != nil {
			return fmt.Errorf("bool variation: %w", err)
		}

		return nil
	})
}

func BenchmarkStringVar_NoRule100(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.StringVariation("string-no-rule-100", user, fixtures.LogLevelError)
		if err != nil {
			return fmt.Errorf("string variation: %w", err)
		}

		return nil
	})
}

func BenchmarkStringVar_NoRule0(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.StringVariation("string-no-rule-0", user, fixtures.LogLevelError)
		if err != nil {
			return fmt.Errorf("string variation: %w", err)
		}

		return nil
	})
}

func BenchmarkStringVar_NoRule50(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.StringVariation("string-no-rule-50", user, fixtures.LogLevelError)
		if err != nil {
			return fmt.Errorf("string variation: %w", err)
		}

		return nil
	})
}

func BenchmarkStringVar_Rule(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.StringVariation("string-rule", user, fixtures.LogLevelError)
		if err != nil {
			return fmt.Errorf("string variation: %w", err)
		}

		return nil
	})
}

func BenchmarkStringVar_RuleComplex(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.StringVariation("string-rule-complex", user, fixtures.LogLevelError)
		if err != nil {
			return fmt.Errorf("string variation: %w", err)
		}

		return nil
	})
}

func BenchmarkStringVar_RolloutProgressive(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.StringVariation("string-rollout-progressive", user, fixtures.LogLevelError)
		if err != nil {
			return fmt.Errorf("string variation: %w", err)
		}

		return nil
	})
}

func BenchmarkStringVar_RolloutScheduled(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.StringVariation("string-rollout-scheduled", user, fixtures.LogLevelError)
		if err != nil {
			return fmt.Errorf("string variation: %w", err)
		}

		return nil
	})
}

func BenchmarkIntVar_NoRule100(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.IntVariation("int-no-rule-100", user, 4)
		if err != nil {
			return fmt.Errorf("int variation: %w", err)
		}

		return nil
	})
}

func BenchmarkIntVar_NoRule0(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.IntVariation("int-no-rule-0", user, 4)
		if err != nil {
			return fmt.Errorf("int variation: %w", err)
		}

		return nil
	})
}

func BenchmarkIntVar_NoRule50(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.IntVariation("int-no-rule-50", user, 4)
		if err != nil {
			return fmt.Errorf("int variation: %w", err)
		}

		return nil
	})
}

func BenchmarkIntVar_Rule(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.IntVariation("int-rule", user, 4)
		if err != nil {
			return fmt.Errorf("int variation: %w", err)
		}

		return nil
	})
}

func BenchmarkIntVar_RuleComplex(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.IntVariation("int-rule-complex", user, 4)
		if err != nil {
			return fmt.Errorf("int variation: %w", err)
		}

		return nil
	})
}

func BenchmarkIntVar_RolloutProgressive(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.IntVariation("int-rollout-progressive", user, 4)
		if err != nil {
			return fmt.Errorf("int variation: %w", err)
		}

		return nil
	})
}

func BenchmarkIntVar_RolloutScheduled(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.IntVariation("int-rollout-scheduled", user, 4)
		if err != nil {
			return fmt.Errorf("int variation: %w", err)
		}

		return nil
	})
}

func BenchmarkFloat64Var_NoRule100(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.Float64Variation("float64-no-rule-100", user, 4.0)
		if err != nil {
			return fmt.Errorf("float64 variation: %w", err)
		}

		return nil
	})
}

func BenchmarkFloat64Var_NoRule0(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.Float64Variation("float64-no-rule-0", user, 4.0)
		if err != nil {
			return fmt.Errorf("float64 variation: %w", err)
		}

		return nil
	})
}

func BenchmarkFloat64Var_NoRule50(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.Float64Variation("float64-no-rule-50", user, 4.0)
		if err != nil {
			return fmt.Errorf("float64 variation: %w", err)
		}

		return nil
	})
}

func BenchmarkFloat64Var_Rule(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.Float64Variation("float64-rule", user, 4.0)
		if err != nil {
			return fmt.Errorf("float64 variation: %w", err)
		}

		return nil
	})
}

func BenchmarkFloat64Var_RuleComplex(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.Float64Variation("float64-rule-complex", user, 4.0)
		if err != nil {
			return fmt.Errorf("float64 variation: %w", err)
		}

		return nil
	})
}

func BenchmarkFloat64Var_RolloutProgressive(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.Float64Variation("float64-rollout-progressive", user, 4.0)
		if err != nil {
			return fmt.Errorf("float64 variation: %w", err)
		}

		return nil
	})
}

func BenchmarkFloat64Var_RolloutScheduled(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.Float64Variation("float64-rollout-scheduled", user, 4.0)
		if err != nil {
			return fmt.Errorf("float64 variation: %w", err)
		}

		return nil
	})
}

func BenchmarkJSONVar_NoRule100(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.JSONVariation("json-no-rule-100", user, map[string]any{sdkDefault: fixtures.FlagsetDefault})
		if err != nil {
			return fmt.Errorf("jsonvariation: %w", err)
		}

		return nil
	})
}

func BenchmarkJSONVar_NoRule0(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.JSONVariation("json-no-rule-0", user, map[string]any{sdkDefault: fixtures.FlagsetDefault})
		if err != nil {
			return fmt.Errorf("jsonvariation: %w", err)
		}

		return nil
	})
}

func BenchmarkJSONVar_NoRule50(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.JSONVariation("json-no-rule-50", user, map[string]any{sdkDefault: fixtures.FlagsetDefault})
		if err != nil {
			return fmt.Errorf("jsonvariation: %w", err)
		}

		return nil
	})
}

func BenchmarkJSONVar_Rule(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.JSONVariation("json-rule", user, map[string]any{sdkDefault: fixtures.FlagsetDefault})
		if err != nil {
			return fmt.Errorf("jsonvariation: %w", err)
		}

		return nil
	})
}

func BenchmarkJSONVar_RuleComplex(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.JSONVariation("json-rule-complex", user, map[string]any{sdkDefault: fixtures.FlagsetDefault})
		if err != nil {
			return fmt.Errorf("jsonvariation: %w", err)
		}

		return nil
	})
}

func BenchmarkJSONVar_RolloutProgressive(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.JSONVariation(
			"json-rollout-progressive",
			user,
			map[string]any{sdkDefault: fixtures.FlagsetDefault},
		)
		if err != nil {
			return fmt.Errorf("jsonvariation: %w", err)
		}

		return nil
	})
}

func BenchmarkJSONVar_RolloutScheduled(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.JSONVariation(
			"json-rollout-scheduled",
			user,
			map[string]any{sdkDefault: fixtures.FlagsetDefault},
		)
		if err != nil {
			return fmt.Errorf("jsonvariation: %w", err)
		}

		return nil
	})
}

func BenchmarkJSONArrayVar_NoRule100(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.JSONArrayVariation("jsonArr-no-rule-100", user, []any{sdkDefault, fixtures.FlagsetDefault})
		if err != nil {
			return fmt.Errorf("jsonarray variation: %w", err)
		}

		return nil
	})
}

func BenchmarkJSONArrayVar_NoRule0(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.JSONArrayVariation("jsonArr-no-rule-0", user, []any{sdkDefault, fixtures.FlagsetDefault})
		if err != nil {
			return fmt.Errorf("jsonarray variation: %w", err)
		}

		return nil
	})
}

func BenchmarkJSONArrayVar_NoRule50(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.JSONArrayVariation("jsonArr-no-rule-50", user, []any{sdkDefault, fixtures.FlagsetDefault})
		if err != nil {
			return fmt.Errorf("jsonarray variation: %w", err)
		}

		return nil
	})
}

func BenchmarkJSONArrayVar_Rule(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.JSONArrayVariation("jsonArr-rule", user, []any{sdkDefault, fixtures.FlagsetDefault})
		if err != nil {
			return fmt.Errorf("jsonarray variation: %w", err)
		}

		return nil
	})
}

func BenchmarkJSONArrayVar_RuleComplex(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.JSONArrayVariation("jsonArr-rule-complex", user, []any{sdkDefault, fixtures.FlagsetDefault})
		if err != nil {
			return fmt.Errorf("jsonarray variation: %w", err)
		}

		return nil
	})
}

func BenchmarkJSONArrayVar_RolloutProgressive(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.JSONArrayVariation(
			"jsonArr-rollout-progressive",
			user,
			[]any{sdkDefault, fixtures.FlagsetDefault},
		)
		if err != nil {
			return fmt.Errorf("jsonarray variation: %w", err)
		}

		return nil
	})
}

func BenchmarkJSONArrayVar_RolloutScheduled(b *testing.B) {
	benchVariation(b, func(client *semaphore.Client, user ffcontext.Context) error {
		_, err := client.JSONArrayVariation(
			"jsonArr-rollout-scheduled",
			user,
			[]any{sdkDefault, fixtures.FlagsetDefault},
		)
		if err != nil {
			return fmt.Errorf("jsonarray variation: %w", err)
		}

		return nil
	})
}

func newBenchClient(b *testing.B, yaml string, withExporter bool) *semaphore.Client {
	b.Helper()
	dir := b.TempDir()
	path := filepath.Join(dir, "flags.yaml")
	require.NoError(b, os.WriteFile(path, []byte(yaml), 0o600))

	cfg := semaphore.Config{
		PollingInterval:                 time.Hour,
		Retriever:                       &fileretriever.Retriever{Path: path},
		LeveledLogger:                   nil,
		Name:                            nil,
		EvaluationContextEnrichment:     nil,
		Segments:                        nil,
		SegmentProvider:                 nil,
		PersistentFlagConfigurationFile: "",
		FileFormat:                      "",
		Environment:                     "",
		Notifiers:                       nil,
		DataExporters:                   nil,
		Retrievers:                      nil,
		DataExporter: semaphore.DataExporter{
			Exporter:          nil,
			ExporterEventType: "",
			FlushInterval:     0,
			MaxEventInMemory:  0,
			MaxQueuedEvents:   0,
		},
		EventQueueSize:             0,
		ExporterCleanQueueInterval: 0,
		StartWithRetrieverError:    false,
		Offline:                    false,
		DisableNotifierOnInit:      false,
		EnablePollingJitter:        false,
	}
	if withExporter {
		cfg.DataExporter = semaphore.DataExporter{
			FlushInterval:    time.Second,
			MaxEventInMemory: 10000,
			Exporter:         loadtest.NewExporter(loadtest.ExporterDiscard),
		}
	}

	c, err := semaphore.New(&cfg)
	require.NoError(b, err)

	return c
}

// getScenarioClient starts a client on the scenarios flags, closed when the benchmark ends.
func getScenarioClient(b *testing.B) *semaphore.Client {
	b.Helper()
	c := newBenchClient(b, loadtest.FlagsYAML(), true)
	b.Cleanup(c.Close)

	return c
}

// benchContext builds a realistic evaluation context (about 10 attributes).
func benchContext(i int) ffcontext.EvaluationContext {
	return ffcontext.NewEvaluationContextBuilder(fmt.Sprintf(fixtures.UserKeyFormat, i%1000)).
		AddCustom("email", fmt.Sprintf("user-%d@example.com", i%1000)).
		AddCustom("country", "FR").
		AddCustom("age", 34).
		AddCustom(fixtures.AttrPlan, "pro").
		AddCustom(regionName, "eu-west-1").
		AddCustom("beta", true).
		AddCustom("version", "1.42.0").
		AddCustom("device", "ios").
		AddCustom("company", "acme").
		Build()
}

func evalOne(client *semaphore.Client, key, typ string, ctx ffcontext.Context) error {
	var err error

	switch typ {
	case "string":
		_, err = client.StringVariation(key, ctx, "x")
	case protocol.FormatJSON:
		_, err = client.JSONVariation(key, ctx, map[string]any{})
	default:
		_, err = client.BoolVariation(key, ctx, false)
	}

	if err != nil {
		return fmt.Errorf("bool variation: %w", err)
	}

	return nil
}

// BenchmarkScenarios evaluates every scenario/type with event tracking OFF and ON, sequentially.
func BenchmarkScenarios(b *testing.B) {
	client := getScenarioClient(b)

	for _, scenario := range loadtest.Scenarios() {
		for _, typ := range loadtest.Types() {
			for _, track := range []bool{false, true} {
				// to keep the matrix readable, only bool is run for every scenario;
				// string and json are run for the no-rule and the targeting scenarios.
				if typ != fixtures.BoolType && scenario != "norule" && scenario != "rule" {
					continue
				}

				key := loadtest.FlagKey(scenario, typ, track)
				name := fmt.Sprintf("%s/%s/track=%t", scenario, typ, track)
				b.Run(name, func(b *testing.B) { benchFreshContext(b, client, key, typ) })
			}
		}
	}
}

// BenchmarkScenariosParallel is the same matrix as BenchmarkScenarios using all cores.
func BenchmarkScenariosParallel(b *testing.B) {
	client := getScenarioClient(b)

	for _, sc := range loadtest.Scenarios() {
		for _, track := range []bool{false, true} {
			key := loadtest.FlagKey(sc, fixtures.BoolType, track)
			b.Run(fmt.Sprintf("%s/bool/track=%t", sc, track), func(b *testing.B) {
				b.ReportAllocs()
				b.RunParallel(func(pb *testing.PB) {
					i := 0
					for pb.Next() {
						i++

						err := evalOne(client, key, fixtures.BoolType, benchContext(i))
						if err != nil {
							assert.NoError(b, err)

							return
						}
					}
				})
			})
		}
	}
}

// BenchmarkAllFlagsState measures AllFlagsState for 1, 10, 100 and 1000 flags.
func BenchmarkAllFlagsState(b *testing.B) {
	for _, numFlags := range []int{1, 10, 100, 1000} {
		client := newBenchClient(b, loadtest.ManyFlagsYAML(numFlags), false)
		b.Run(fmt.Sprintf("flags=%d", numFlags), func(b *testing.B) {
			b.ReportAllocs()

			for i := range b.N {
				s := client.AllFlagsState(benchContext(i))
				require.Len(b, s.GetFlags(), numFlags, "expected %d flags", numFlags)
			}
		})
		b.Run(fmt.Sprintf("flags=%d/parallel", numFlags), func(b *testing.B) {
			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				i := 0
				for pb.Next() {
					i++
					_ = client.AllFlagsState(benchContext(i))
				}
			})
		})
		client.Close()
	}
}

// BenchmarkScenariosPrebuiltContext measures the engine alone: the evaluation context (about 10
// attributes) is built once and shared, as a service that reuses its contexts would do.
func BenchmarkScenariosPrebuiltContext(b *testing.B) {
	client := getScenarioClient(b)
	ctx := benchContext(5)

	for _, sc := range loadtest.Scenarios() {
		for _, track := range []bool{false, true} {
			key := loadtest.FlagKey(sc, fixtures.BoolType, track)
			name := fmt.Sprintf("%s/track=%t", sc, track)
			b.Run(name, func(b *testing.B) { benchEvalSerial(b, client, key, ctx) })
			b.Run(name+"/parallel", func(b *testing.B) { benchEvalParallel(b, client, key, ctx) })
		}
	}
}

// benchEvalSerial evaluates the bool flag again and again with the context.
func benchEvalSerial(b *testing.B, client *semaphore.Client, key string, ctx ffcontext.Context) {
	b.Helper()
	b.ReportAllocs()

	for b.Loop() {
		err := evalOne(client, key, fixtures.BoolType, ctx)
		if err != nil {
			require.NoError(b, err)
		}
	}
}

// benchEvalParallel evaluates the bool flag again and again with the context, from all the cores.
func benchEvalParallel(b *testing.B, client *semaphore.Client, key string, ctx ffcontext.Context) {
	b.Helper()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			err := evalOne(client, key, fixtures.BoolType, ctx)
			if err != nil {
				assert.NoError(b, err)

				return
			}
		}
	})
}

// benchFreshContext evaluates the flag again and again, with a new context for each evaluation.
func benchFreshContext(b *testing.B, client *semaphore.Client, key, typ string) {
	b.Helper()
	b.ReportAllocs()

	for i := range b.N {
		err := evalOne(client, key, typ, benchContext(i))
		if err != nil {
			require.NoError(b, err)
		}
	}
}

// BenchmarkVariationFlagSetSize measures one evaluation of a flag with no rule, of a flag with a query and of a flag
// with a percentage rollout, in a flag set of 1, 100 and 1000 flags, serial and from all the cores: the cost of one
// evaluation must not depend on the number of flags in the set. The context is built once.
func BenchmarkVariationFlagSetSize(b *testing.B) {
	ctx := benchContext(5)

	for _, numFlags := range []int{1, 100, 1000} {
		client := newBenchClient(b, loadtest.ManyFlagsYAML(numFlags), false)

		for _, flag := range []struct {
			name string
			key  string
			// minFlags is the number of flags that the set needs for the flag to exist
			minFlags int
		}{
			{name: "static", key: "flag-0", minFlags: 1},
			{name: "query", key: "flag-1", minFlags: 2},
			{name: "percentage", key: "flag-2", minFlags: 3},
		} {
			if numFlags < flag.minFlags {
				continue
			}

			name := fmt.Sprintf("flags=%d/%s", numFlags, flag.name)

			b.Run(name+"/serial", func(b *testing.B) { benchEvalSerial(b, client, flag.key, ctx) })
			b.Run(name+"/parallel", func(b *testing.B) { benchEvalParallel(b, client, flag.key, ctx) })
		}

		client.Close()
	}
}
