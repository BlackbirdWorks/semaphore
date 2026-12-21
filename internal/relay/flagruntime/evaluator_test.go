package flagruntime_test

import (
	"encoding/json/v2"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

func shapesSet(tb testing.TB) *flagruntime.FlagSet {
	tb.Helper()

	return runtimeOf(tb, readFile(tb, shapesFile), "yaml")
}

// The SDK default of the caller is returned as given: the evaluator does not copy what the caller owns.
func TestEvaluator_DefaultValueIsReturnedAsGiven(t *testing.T) {
	t.Parallel()

	set := shapesSet(t)
	eval := flagruntime.NewEvaluator(newService(t), nil)
	dflt := map[string]any{"d": 1}

	res, err := eval.RawVariation(t.Context(), set, missingKey, ffcontext.NewEvaluationContext("u"), dflt)
	require.ErrorIs(t, err, flagruntime.ErrFlagNotPresent)

	got, ok := res.Value.(map[string]any)
	require.True(t, ok)

	got["d"] = 2

	assert.Equal(t, 2, dflt["d"])
	assert.Equal(t, flagdef.ErrorCodeFlagNotFound, res.ErrorCode)
}

// The hook gets the event of a tracked evaluation, and only then: nothing for a flag that does not track, nothing
// without a hook (the evaluation works), and the event describes the enriched context.
func TestEvaluator_TrackEventHook(t *testing.T) {
	t.Parallel()

	set := shapesSet(t)
	ctx := ffcontext.NewEvaluationContext("user-1")

	tests := []struct {
		enrichment map[string]any
		name       string
		flag       string
		wantKind   string
		wantEvents int
		withHook   bool
		// wantFlagTracks is the trackEvents setting of the flag of the row, asserted on the result
		wantFlagTracks bool
	}{
		{
			name:           "tracked flag",
			flag:           trackedFlag,
			withHook:       true,
			wantEvents:     1,
			wantKind:       "user",
			wantFlagTracks: true,
		},
		{name: "untracked flag", flag: "bool-untracked", withHook: true, wantEvents: 0, wantFlagTracks: false},
		{name: "no hook", flag: trackedFlag, withHook: false, wantEvents: 0, wantFlagTracks: true},
		{
			name: "anonymous by enrichment", flag: trackedFlag, withHook: true, wantEvents: 1, wantFlagTracks: true,
			enrichment: map[string]any{"anonymous": true}, wantKind: "anonymousUser",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var events []*exporter.FeatureEvent

			cfg := &flagruntime.EvaluatorConfig{
				EvaluationContextEnrichment: tt.enrichment,
				FlagSetEnrichment:           nil,
				TrackEvent:                  nil,
				Environment:                 "",
				DisableSemaphoreMetadata:    false,
			}
			if tt.withHook {
				cfg.TrackEvent = func(event *exporter.FeatureEvent) { events = append(events, event) }
			}

			eval := flagruntime.NewEvaluator(newService(t), cfg)

			res, err := eval.RawVariation(t.Context(), set, tt.flag, ctx, nil)
			require.NoError(t, err)
			assert.Equal(t, tt.wantFlagTracks, res.TrackEvents, "the trackEvents setting of the flag")

			require.Len(t, events, tt.wantEvents)

			if tt.wantEvents > 0 {
				assert.Equal(t, tt.flag, events[0].Key)
				assert.Equal(t, "SERVER", events[0].Source)
				assert.Equal(t, tt.wantKind, events[0].ContextKind)
			}
		})
	}
}

// A nil flag set (not available) answers like an empty one; nil configuration is the zero configuration.
func TestEvaluator_NilFlagSet(t *testing.T) {
	t.Parallel()

	eval := flagruntime.NewEvaluator(newService(t), nil)
	ctx := ffcontext.NewEvaluationContext("u")

	res, err := eval.RawVariation(t.Context(), nil, "x", ctx, "dflt")
	require.ErrorIs(t, err, flagruntime.ErrFlagNotPresent)
	assert.Equal(t, flagdef.ErrorCodeFlagNotFound, res.ErrorCode)
	assert.Equal(t, "dflt", res.Value)

	all := eval.AllFlagsState(t.Context(), nil, ctx)
	assert.True(t, all.IsValid())
	assert.Empty(t, all.GetFlags())
	assert.Equal(t, `{"valid":true}`, mustJSON(t, all))

	listed := eval.GetFlagStates(t.Context(), nil, ctx, []string{"x"})
	assert.Empty(t, listed.GetFlags())

	var set *flagruntime.FlagSet

	assert.Empty(t, set.Configuration(nil))

	change, err := set.Change()
	require.NoError(t, err)
	assert.Equal(t, flagruntime.FlagChange{Hash: evalcore.Hash("{}"), Flags: map[string]uint32{}}, change,
		"the hash of the canonical empty table, not the one that the call answered")
	assert.Empty(t, eval.EvaluationContextEnrichment(nil))
}

// A flag set with its own enrichment evaluates with it, the others with the default one.
func TestEvaluator_PerFlagSetEnrichment(t *testing.T) {
	t.Parallel()

	data := []byte("pro-only:\n  variations:\n    on: true\n    off: false\n  targeting:\n" +
		"    - query: plan eq \"pro\"\n      variation: on\n  defaultRule:\n    variation: off\n")
	run := runtimeWith(t, objs{
		flagsName: obj(flagruntime.KindFlags, data),
		setsName: setsObj(t,
			fset(proPlan, src(flagsName), "key-pro"),
			fset(freePlan, src(flagsName), "key-free"),
			fset("plain", src(flagsName), "key-plain")),
	})
	eval := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
		EvaluationContextEnrichment: map[string]any{planAttr: freePlan},
		FlagSetEnrichment:           map[string]map[string]any{proPlan: {planAttr: proPlan}},
		Environment:                 prodEnv,
		TrackEvent:                  nil,
		DisableSemaphoreMetadata:    false,
	})
	ctx := ffcontext.NewEvaluationContext("u")

	tests := []struct {
		wantValue      any
		wantEnrichment map[string]any
		flagSet        string
	}{
		{flagSet: proPlan, wantValue: true, wantEnrichment: map[string]any{planAttr: proPlan}},
		{flagSet: freePlan, wantValue: false, wantEnrichment: map[string]any{planAttr: freePlan}},
		{flagSet: "plain", wantValue: false, wantEnrichment: map[string]any{planAttr: freePlan}},
	}

	for _, tt := range tests {
		t.Run(tt.flagSet, func(t *testing.T) {
			t.Parallel()

			set := run.FlagSets[tt.flagSet]
			res, err := eval.RawVariation(t.Context(), set, "pro-only", ctx, nil)
			require.NoError(t, err)
			assert.Equal(t, tt.wantValue, res.Value)
			assert.Equal(t, tt.wantEnrichment, eval.EvaluationContextEnrichment(set))
		})
	}
}

// The enrichment the caller passes is copied deeply, for the default and for a flag set that has its own: changing
// the input of either, or the output of either, at the top level or in a nested map or slice, changes nothing: not
// the other input's copy, not either output, not the evaluations. Each mutation runs against every target, and each
// row asserts that its change took effect on its target, so none is vacuous. A shallow copy of any of the four fails.
func TestEvaluator_EnrichmentIsCopied(t *testing.T) {
	t.Parallel()

	targets := []struct {
		pick func(defIn, namedIn, defOut, namedOut map[string]any) map[string]any
		name string
	}{
		{name: "default input", pick: func(defIn, _, _, _ map[string]any) map[string]any { return defIn }},
		{name: "named input", pick: func(_, namedIn, _, _ map[string]any) map[string]any { return namedIn }},
		{name: "default output", pick: func(_, _, defOut, _ map[string]any) map[string]any { return defOut }},
		{name: "named output", pick: func(_, _, _, namedOut map[string]any) map[string]any { return namedOut }},
	}

	mutations := []struct {
		change      func(target map[string]any)
		wantChanged map[string]any // the target after the change
		name        string
	}{
		{
			name:   "top level key",
			change: func(target map[string]any) { target[planAttr] = mutated },
			wantChanged: map[string]any{
				planAttr: mutated,
				orgKey:   map[string]any{nameKey: acmeOrg},
				tagsKey:  []any{"a", "b"},
			},
		},
		{
			name: "nested map",
			change: func(target map[string]any) {
				nested, _ := target[orgKey].(map[string]any)
				nested[nameKey] = mutated
			},
			wantChanged: map[string]any{
				planAttr: proPlan,
				orgKey:   map[string]any{nameKey: mutated},
				tagsKey:  []any{"a", "b"},
			},
		},
		{
			name: "nested slice",
			change: func(target map[string]any) {
				tags, _ := target[tagsKey].([]any)
				tags[0] = mutated
			},
			wantChanged: map[string]any{
				planAttr: proPlan, orgKey: map[string]any{nameKey: acmeOrg}, tagsKey: []any{mutated, "b"},
			},
		},
	}

	newEnrichment := func() map[string]any {
		return map[string]any{planAttr: proPlan, orgKey: map[string]any{nameKey: acmeOrg}, tagsKey: []any{"a", "b"}}
	}

	// two flag sets that use one flag, which is on only when the enrichment says the organisation is acme (the query
	// language reads no list, so the nested slice is checked through the maps that are held and read again)
	data := []byte("org-flag:\n  variations:\n    on: true\n    off: false\n  targeting:\n" +
		"    - query: org.name eq \"acme\"\n      variation: on\n  defaultRule:\n    variation: off\n")
	run := runtimeWith(t, objs{
		flagsName: obj(flagruntime.KindFlags, data),
		setsName:  setsObj(t, fset(namedSet, src(flagsName), "key-named"), fset("other", src(flagsName), "key-other")),
	})

	for _, target := range targets {
		for _, mutation := range mutations {
			t.Run(target.name+"/"+mutation.name, func(t *testing.T) {
				t.Parallel()

				defIn, namedIn := newEnrichment(), newEnrichment()
				eval := flagruntime.NewEvaluator(newService(t), &flagruntime.EvaluatorConfig{
					EvaluationContextEnrichment: defIn,
					FlagSetEnrichment:           map[string]map[string]any{namedSet: namedIn},
					Environment:                 prodEnv,
					TrackEvent:                  nil,
					DisableSemaphoreMetadata:    false,
				})

				named, other := run.FlagSets[namedSet], run.FlagSets["other"]
				defOut, namedOut := eval.EvaluationContextEnrichment(other), eval.EvaluationContextEnrichment(named)

				picked := target.pick(defIn, namedIn, defOut, namedOut)
				mutation.change(picked)

				// the change took effect on the target of the row, and only there (the row is not vacuous)
				assert.Equal(t, mutation.wantChanged, picked, "the target was changed")

				// and reached nothing else: the maps already held (the other three), fresh reads and the evaluations
				held := map[string]map[string]any{
					"default input": defIn, "named input": namedIn, "default output": defOut, "named output": namedOut,
				}
				for name, got := range held {
					if name != target.name {
						assert.Equal(t, newEnrichment(), got, "the map held as the %s", name)
					}
				}

				assert.Equal(t, newEnrichment(), eval.EvaluationContextEnrichment(other), "the default output")
				assert.Equal(t, newEnrichment(), eval.EvaluationContextEnrichment(named), "the named output")

				for _, set := range []*flagruntime.FlagSet{named, other} {
					res, err := eval.RawVariation(
						t.Context(),
						set,
						"org-flag",
						ffcontext.NewEvaluationContext("u"),
						nil,
					)
					require.NoError(t, err)
					assert.Equal(t, true, res.Value, "the evaluation of %s", set.Name)
				}
			})
		}
	}
}

// The response metadata is the one the version 1 OFREP handler writes: the cacheable keys only for a cacheable
// result, the Semaphore one only when it is not disabled, and the metadata of the result is the map that is extended.
func TestEvaluator_ResponseMetadata(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantKeys map[string]any
		in       model.RawVarResult
		name     string
		disable  bool
	}{
		{name: "not cacheable, no metadata", in: model.RawVarResult{
			MetadataOwned: false,
			TrackEvents:   false,
			VariationType: "",
			Failed:        false,
			Version:       "",
			Reason:        "",
			ErrorCode:     "",
			ErrorDetails:  "",
			Value:         nil,
			Cacheable:     false,
			Metadata:      nil,
			SegmentStatus: 0,
		}, wantKeys: nil},
		{
			name: "not cacheable keeps its metadata", in: model.RawVarResult{
				MetadataOwned: false,
				Metadata:      map[string]any{"a": 1},
				TrackEvents:   false,
				VariationType: "",
				Failed:        false,
				Version:       "",
				Reason:        "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Value:         nil,
				Cacheable:     false,
				SegmentStatus: 0,
			},
			wantKeys: map[string]any{"a": 1},
		},
		{
			name: "cacheable without metadata", in: model.RawVarResult{
				MetadataOwned: false,
				Cacheable:     true,
				TrackEvents:   false,
				VariationType: "",
				Failed:        false,
				Version:       "",
				Reason:        "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Value:         nil,
				Metadata:      nil,
				SegmentStatus: 0,
			},
			wantKeys: map[string]any{flagruntime.MetadataCacheable: true, flagruntime.LegacyMetadataCacheable: true},
		},
		{
			name: "cacheable with metadata",
			in: model.RawVarResult{
				MetadataOwned: false,
				Cacheable:     true,
				Metadata:      map[string]any{"a": 1},
				TrackEvents:   false,
				VariationType: "",
				Failed:        false,
				Version:       "",
				Reason:        "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Value:         nil,
				SegmentStatus: 0,
			},
			wantKeys: map[string]any{
				"a":                                 1,
				flagruntime.MetadataCacheable:       true,
				flagruntime.LegacyMetadataCacheable: true,
			},
		},
		{
			name: "segment status, not cacheable", in: model.RawVarResult{
				MetadataOwned: false,
				SegmentStatus: segment.StatusStale,
				TrackEvents:   false,
				VariationType: "",
				Failed:        false,
				Version:       "",
				Reason:        "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Value:         nil,
				Cacheable:     false,
				Metadata:      nil,
			},
			wantKeys: map[string]any{flagruntime.MetadataSegmentStatus: "STALE"},
		},
		{
			name: "segment status and cacheable, with metadata",
			in: model.RawVarResult{
				MetadataOwned: false,
				Cacheable:     true, SegmentStatus: segment.StatusStoreError, Metadata: map[string]any{"a": 1},
				TrackEvents:   false,
				VariationType: "",
				Failed:        false,
				Version:       "",
				Reason:        "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Value:         nil,
			},
			wantKeys: map[string]any{
				"a":                                 1,
				flagruntime.MetadataSegmentStatus:   "STORE_ERROR",
				flagruntime.MetadataCacheable:       true,
				flagruntime.LegacyMetadataCacheable: true,
			},
		},
		{name: "healthy segment status is not reported", in: model.RawVarResult{
			MetadataOwned: false,
			SegmentStatus: segment.StatusHealthy,
			TrackEvents:   false,
			VariationType: "",
			Failed:        false,
			Version:       "",
			Reason:        "",
			ErrorCode:     "",
			ErrorDetails:  "",
			Value:         nil,
			Cacheable:     false,
			Metadata:      nil,
		}},
		{
			name: "segment status, Semaphore keys disabled",
			in: model.RawVarResult{
				MetadataOwned: false,
				SegmentStatus: segment.StatusStoreError,
				TrackEvents:   false,
				VariationType: "",
				Failed:        false,
				Version:       "",
				Reason:        "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Value:         nil,
				Cacheable:     false,
				Metadata:      nil,
			}, disable: true,
		},
		{
			name: "cacheable, Semaphore key disabled", in: model.RawVarResult{
				MetadataOwned: false,
				Cacheable:     true,
				TrackEvents:   false,
				VariationType: "",
				Failed:        false,
				Version:       "",
				Reason:        "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Value:         nil,
				Metadata:      nil,
				SegmentStatus: 0,
			}, disable: true,
			wantKeys: map[string]any{flagruntime.LegacyMetadataCacheable: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			eval := flagruntime.NewEvaluator(
				newService(t),
				&flagruntime.EvaluatorConfig{
					DisableSemaphoreMetadata:    tt.disable,
					EvaluationContextEnrichment: nil,
					FlagSetEnrichment:           nil,
					TrackEvent:                  nil,
					Environment:                 "",
				},
			)

			assert.Equal(t, tt.wantKeys, eval.ResponseMetadata(&tt.in))
		})
	}

	assert.Equal(t, ofrep.MetadataCacheable, flagruntime.MetadataCacheable)
	assert.Equal(t, ofrep.LegacyMetadataCacheable, flagruntime.LegacyMetadataCacheable)
}

// Evaluations that run while the engine swaps generations see one whole generation. Many goroutines evaluate the
// same object flag with nested metadata and encode everything they got (the value, the metadata, the states, the
// hashes), the way the handlers do, while reloads replace the flags: under -race this proves that the shared parts
// (the value and the nested metadata containers are the flag's own) are only ever read, and that each result is
// internally consistent: the value, the metadata and the number of the same generation.
func TestEvaluator_ConcurrentReadersAndSwaps(t *testing.T) {
	t.Parallel()

	const (
		readers     = 6
		generations = 40
	)

	flagsOf := func(gen int) []byte {
		return fmt.Appendf(
			nil,
			"obj:\n  variations:\n    v:\n      gen: %d\n      list: [%d, {deep: [%d]}]\n  defaultRule:\n    variation: v\n"+
				"  metadata:\n    gen: %d\n    nested:\n      gen: %d\n      tags: [a, b]\n"+
				"num:\n  variations:\n    v: %d\n  defaultRule:\n    variation: v\n",
			gen,
			gen,
			gen,
			gen,
			gen,
			gen,
		)
	}
	build := func(gen int) *flagruntime.Content {
		return content(uint64(max(gen, 0)), objs{
			flagsName: obj(flagruntime.KindFlags, flagsOf(gen)),
			setsName:  setsObj(t, fset("a", src(flagsName), keyA), fset("b", src(flagsName), keyB)),
		})
	}

	harness := newRigLogger(t, slog.New(slog.DiscardHandler), flagruntime.Hooks{})
	harness.start()
	harness.feed(build(1))

	eval := flagruntime.NewEvaluator(newService(t), nil)

	// a runtime that is held across every swap below: it must answer as its own generation to the end
	old := harness.holder.Load()
	require.EqualValues(t, 1, old.Generation)

	var (
		stop   atomic.Bool
		wg     sync.WaitGroup
		served atomic.Int64
	)

	for range readers {
		wg.Go(func() {
			ctx := ffcontext.NewEvaluationContext("user")

			// at least one pass, whatever the scheduler does
			for first := true; first || !stop.Load(); first = false {
				run := harness.holder.Load()

				for _, key := range []string{keyA, keyB} {
					set, route := run.Route(key)
					if !assert.Equal(t, flagruntime.RouteFlagSet, route) {
						return
					}

					evaluateAndEncode(t, eval, set, ctx, run.Generation)

					served.Add(1)
				}
			}
		})
	}

	for gen := 2; gen <= generations; gen++ {
		harness.feed(build(gen))
	}

	stop.Store(true)
	wg.Wait()

	for _, key := range []string{keyA, keyB} {
		set, route := old.Route(key)
		require.Equal(t, flagruntime.RouteFlagSet, route)

		evaluateAndEncode(t, eval, set, ffcontext.NewEvaluationContext("user"), old.Generation)
	}

	assert.Positive(t, served.Load())
	assert.EqualValues(t, generations, harness.holder.Load().Generation)
}

// evaluateAndEncode evaluates the flags of a flag set in every way and encodes the results.
// wantGeneration is the generation of the runtime that the flag set was taken from.
func evaluateAndEncode(
	t *testing.T, eval *flagruntime.Evaluator, set *flagruntime.FlagSet, ctx ffcontext.Context, wantGeneration uint64,
) {
	t.Helper()

	raw, err2 := eval.RawVariation(t.Context(), set, "obj", ctx, nil)
	require.NoError(t, err2)

	num, err3 := eval.IntVariationDetails(t.Context(), set, "num", ctx, -1)
	require.NoError(t, err3)

	typed, err4 := eval.JSONVariationDetails(t.Context(), set, "obj", ctx, nil)
	require.NoError(t, err4)

	states := eval.AllFlagsState(t.Context(), set, ctx)
	meta := eval.ResponseMetadata(&raw)

	encoded, err := json.Marshal([]any{raw, typed, states, meta}, jsonkit.Wire())
	if err != nil {
		assert.Fail(t, "the results do not encode", err.Error())

		return
	}

	assert.NotEmpty(t, encoded)

	change, err := set.Change()
	if err != nil {
		assert.Fail(t, "the change answer", err.Error())

		return
	}

	assert.Len(t, change.Flags, 2)

	conf, err := json.Marshal(set.Configuration(nil), jsonkit.Wire())
	if err != nil {
		assert.Fail(t, "the configuration does not encode", err.Error())

		return
	}

	assert.NotEmpty(t, conf)

	val, _ := raw.Value.(map[string]any)
	nested, _ := raw.Metadata["nested"].(map[string]any)

	// the value, the metadata and the number are those of the generation of the runtime that was loaded
	assert.EqualValues(t, wantGeneration, num.Value)
	assert.EqualValues(t, num.Value, val["gen"])
	assert.EqualValues(t, num.Value, raw.Metadata["gen"])
	assert.EqualValues(t, num.Value, nested["gen"])
	assert.Equal(t, val["gen"], typed.Value["gen"])
}
