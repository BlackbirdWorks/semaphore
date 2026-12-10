package flagruntime_test

import (
	"context"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/flagspec/flagcheck"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// The flags that the validation decoded are the ones that the build serves: the answer is the one of a build that
// decodes the tree itself, for all the flags handed, for some of them, and for none.
func TestBuilder_Build_HandedDecodedFlags(t *testing.T) {
	t.Parallel()

	text := treeFlag("a", 1, "") + treeFlag("b", 2, "") + treeFlag("c", 3, "  bogus: 1\n") +
		"d:\n  defaultRule: {variation: zz}\n"

	tests := []struct {
		name string
		// handed is the number of flags, from the first, that the validation decoded: -1 for no hand-over at all
		handed int
		// claimed says that another build took the tree first
		claimed bool
		want    int
	}{
		{name: "every flag handed", handed: 4, want: 1},
		{name: "some flags handed", handed: 2, want: 1},
		{name: "no flag handed", handed: 0, want: 1},
		{name: "no hand-over", handed: -1, want: 1},
		{name: "tree taken by another build, the bytes are read", handed: 4, claimed: true, want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			plain, err := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{}).
				Build(context.Background(), treeContent(t, 1, "yaml", text))
			require.NoError(t, err)

			tree, err := flagspec.ParseFlagsTree([]byte(text))
			require.NoError(t, err)

			entries, ok := tree.Entries()
			require.True(t, ok)

			content := treeHandoffContent(t, 1, text, tree)

			if tt.handed >= 0 {
				decoded, decodeErr := flagcheck.DecodeTree(tree, entries[:tt.handed])
				require.NoError(t, decodeErr)

				object := content.Objects[treeFlagsName]
				object.Decoded = flagruntime.NewDecodedFlags(decoded.Flags())
				content.Objects[treeFlagsName] = object
			}

			if tt.claimed {
				require.True(t, tree.Take())
			}

			got, err := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{}).
				Build(context.Background(), content)
			require.NoError(t, err)

			assert.Equal(t, tt.want, got.Stats.TreesTaken)
			assert.Equal(t, answerOf(t, plain), answerOf(t, got))
		})
	}
}

// The flags that the validation handed over carry nothing that it made: the build resolves their rules against its own
// service, so that service holds the queries of the flags as it does after a build from the bytes, and a rule that
// names a dynamic segment asks the live resolver, whose answer a validation service that is closed could not give.
func TestBuilder_Build_HandedFlagsAreResolvedByTheLiveService(t *testing.T) {
	t.Parallel()

	// the five query texts of the flags, each compiled and parsed once by the service that serves them
	liveStats := flagdef.Stats{QueriesCompiled: 5, QueriesParsed: 5, ValidatedQueries: 5, ParsedQueries: 5}

	tests := []struct {
		name    string
		handed  bool
		wantSvc flagdef.Stats
	}{
		{name: "built from the bytes", wantSvc: liveStats},
		{name: "handed over after the check", handed: true, wantSvc: liveStats},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			source := segmenttest.NewMemorySource(map[string][]string{audienceSegmentName: {memberAlice}})
			svc := newService(t)
			stores := segmentruntime.StoreTable{connAudiences: {Kind: kindRedis, Capabilities: bothStore()}}
			builder := flagruntime.NewBuilder(svc, flagruntime.BuilderOptions{
				SegmentStores: stores, Segments: &segmentruntime.Env{Binder: &memBinder{source: source}},
			})

			gen := viewContent(t, lookupDoc)

			if tt.handed {
				tree, err := flagspec.ParseFlagsTree([]byte(viewFlagsYAML))
				require.NoError(t, err)

				entries, ok := tree.Entries()
				require.True(t, ok)

				decoded, err := flagcheck.DecodeTree(tree, entries)
				require.NoError(t, err)
				// the validation runs, and its service is gone, before the build starts
				require.NoError(t, decoded.Check())

				object := gen.Objects["f1"]
				object.Tree = tree
				object.Decoded = flagruntime.NewDecodedFlags(decoded.Flags())
				gen.Objects["f1"] = object
			}

			set := buildAndCommit(t, builder, gen).Runtime.FlagSets["a"]
			eval := flagruntime.NewEvaluator(newService(t), nil)

			member, err := eval.BoolVariationDetails(
				t.Context(), set, audienceFlag, ffcontext.NewEvaluationContext(memberAlice), false)
			require.NoError(t, err)
			assert.True(t, member.Value, "the live resolver answers for a member")

			other, err := eval.BoolVariationDetails(
				t.Context(), set, audienceFlag, ffcontext.NewEvaluationContext(bobKey), false)
			require.NoError(t, err)
			assert.False(t, other.Value)

			assert.Equal(t, tt.wantSvc, svc.Stats(), "the live service holds the queries of the flags")

			// the rules that are served hold the compiled query that the live service keeps, not one of the validation
			flag, ok := set.Flag(audienceFlag)
			require.True(t, ok)

			rules := flag.GetRules()
			require.NotEmpty(t, rules)

			for i := range rules {
				assert.True(t, svc.KeepsQueryOf(&rules[i]), "rule %d is resolved by the live service", i)
			}

			// the service keeps the queries of the flags for as long as the flags are reachable
			runtime.KeepAlive(set)
		})
	}
}

// A build from the flags that the validation handed over is the build from the bytes, on every valid flag file of the
// repository: the wire form of each flag and its answers for a few contexts are the same. (The structs are not compared
// with [reflect.DeepEqual]: that is noisy for pointers and atomics that hold equal data.)
func TestBuilder_Build_HandedFlagsEqualTheBuildFromBytes(t *testing.T) {
	t.Parallel()

	files, err := filepath.Glob(filepath.Join("..", "..", "..", "flagspec", "testdata", "v1", "valid", "flags-*.yaml"))
	require.NoError(t, err)
	require.NotEmpty(t, files)

	contexts := []ffcontext.Context{
		ffcontext.NewEvaluationContext("alice"),
		ffcontext.NewEvaluationContextBuilder("bob").AddCustom("plan", "pro").AddCustom("age", 30).Build(),
		ffcontext.NewEvaluationContext(""),
	}

	for _, file := range files {
		t.Run(filepath.Base(file), func(t *testing.T) {
			t.Parallel()

			body, readErr := os.ReadFile(file)
			require.NoError(t, readErr)

			plain, buildErr := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{}).
				Build(t.Context(), treeContent(t, 1, "yaml", string(body)))
			require.NoError(t, buildErr)

			tree, parseErr := flagspec.ParseFlagsTree(body)
			require.NoError(t, parseErr)

			content := treeHandoffContent(t, 1, string(body), tree)

			// as the relay does: a file that is not a plain mapping, or that the check refuses, hands nothing over
			if entries, ok := tree.Entries(); ok {
				decoded, decodeErr := flagcheck.DecodeTree(tree, entries)
				require.NoError(t, decodeErr)

				if decoded.Check() == nil {
					object := content.Objects[treeFlagsName]
					object.Decoded = flagruntime.NewDecodedFlags(decoded.Flags())
					content.Objects[treeFlagsName] = object
				}
			}

			handed, buildErr := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{}).
				Build(t.Context(), content)
			require.NoError(t, buildErr)

			assert.Equal(t, answerOf(t, plain).flags, answerOf(t, handed).flags)

			evalPlain := flagruntime.NewEvaluator(newService(t), nil)
			evalHanded := flagruntime.NewEvaluator(newService(t), nil)
			setPlain, setHanded := plain.Runtime.FlagSets[treeSetName], handed.Runtime.FlagSets[treeSetName]

			for _, name := range flagNames(setPlain) {
				for _, evalCtx := range contexts {
					want, wantErr := evalPlain.RawVariation(t.Context(), setPlain, name, evalCtx, false)
					got, gotErr := evalHanded.RawVariation(t.Context(), setHanded, name, evalCtx, false)

					assert.Equal(t, wantErr, gotErr, name)
					assert.Equal(t, want.Value, got.Value, name)
					assert.Equal(t, want.Reason, got.Reason, name)
					assert.Equal(t, want.ErrorCode, got.ErrorCode, name)
					assert.Equal(t, want.VariationType, got.VariationType, name)
				}
			}
		})
	}
}
