package evaluation_test

import (
	"reflect"
	"strconv"
	"testing"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/evaluation"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/model"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

func Test_evaluate(t *testing.T) {
	t.Parallel()

	type args struct {
		flagCtx         flagdef.Context
		flag            flagdef.Flag
		evaluationCtx   ffcontext.Context
		sdkDefaultValue any
		flagKey         string
		expectedType    string
	}

	tests := []struct {
		args         args
		want         model.VariationResult[any]
		errAssertion assert.ErrorAssertionFunc
		name         string
	}{
		{
			name: "Test with a rule name",
			args: args{
				flag: &flagdef.InternalFlag{
					Variations: &map[string]*any{
						"on":                  new(any(true)),
						fixtures.VariationOff: new(any(false)),
					},
					DefaultRule: &flagdef.Rule{
						VariationResult: new("on"),
					},
				},
				flagKey:         fixtures.FlagKeyMy,
				evaluationCtx:   ffcontext.NewEvaluationContext(targetingKeyUUID()),
				flagCtx:         flagdef.Context{Service: flagdef.NewService()},
				expectedType:    "bool",
				sdkDefaultValue: false,
			},
			want: model.VariationResult[any]{
				MetadataOwned: false,
				TrackEvents:   true,
				VariationType: "on",
				Failed:        false,
				Reason:        flagdef.ReasonStatic,
				Value:         true,
				Cacheable:     true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			errAssertion: assert.NoError,
		},
		{
			name: "Test with nil value",
			args: args{
				flag: &flagdef.InternalFlag{
					Variations: &map[string]*any{
						"on":                  nil,
						fixtures.VariationOff: nil,
					},
					DefaultRule: &flagdef.Rule{
						VariationResult: new("on"),
					},
				},
				flagKey:         fixtures.FlagKeyMy,
				evaluationCtx:   ffcontext.NewEvaluationContext(targetingKeyUUID()),
				flagCtx:         flagdef.Context{Service: flagdef.NewService()},
				expectedType:    "bool",
				sdkDefaultValue: false,
			},
			want: model.VariationResult[any]{
				MetadataOwned: false,
				VariationType: "on",
				Failed:        false,
				Reason:        flagdef.ReasonStatic,
				Value:         nil,
				Cacheable:     true,
				TrackEvents:   true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			errAssertion: assert.NoError,
		},
		{
			name: "Test with float64 value and int expected",
			args: args{
				flag: &flagdef.InternalFlag{
					Variations: &map[string]*any{
						"on":                  new(any(float64(3))),
						fixtures.VariationOff: new(any(float64(0))),
					},
					DefaultRule: &flagdef.Rule{
						VariationResult: new("on"),
					},
				},
				flagKey:         fixtures.FlagKeyMy,
				evaluationCtx:   ffcontext.NewEvaluationContext(targetingKeyUUID()),
				flagCtx:         flagdef.Context{Service: flagdef.NewService()},
				expectedType:    fixtures.IntType,
				sdkDefaultValue: 0,
			},
			want: model.VariationResult[any]{
				MetadataOwned: false,
				VariationType: "on",
				Failed:        false,
				Reason:        flagdef.ReasonStatic,
				Value:         3,
				Cacheable:     true,
				TrackEvents:   true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			errAssertion: assert.NoError,
		},
		{
			name: "Test with float64 value and int expected",
			args: args{
				flag: &flagdef.InternalFlag{
					Variations: &map[string]*any{
						"on":                  new(any(float64(3))),
						fixtures.VariationOff: new(any(float64(0))),
					},
					DefaultRule: &flagdef.Rule{
						VariationResult: new("on"),
					},
				},
				flagKey:         fixtures.FlagKeyMy,
				evaluationCtx:   ffcontext.NewEvaluationContext(targetingKeyUUID()),
				flagCtx:         flagdef.Context{Service: flagdef.NewService()},
				expectedType:    fixtures.IntType,
				sdkDefaultValue: 0,
			},
			want: model.VariationResult[any]{
				MetadataOwned: false,
				VariationType: "on",
				Failed:        false,
				Reason:        flagdef.ReasonStatic,
				Value:         3,
				Cacheable:     true,
				TrackEvents:   true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			errAssertion: assert.NoError,
		},
		{
			name: "Test with float64 value and float expected",
			args: args{
				flag: &flagdef.InternalFlag{
					Variations: &map[string]*any{
						"on":                  new(any(float64(3.5))),
						fixtures.VariationOff: new(any(float64(0.3))),
					},
					DefaultRule: &flagdef.Rule{
						VariationResult: new("on"),
					},
				},
				flagKey:         fixtures.FlagKeyMy,
				evaluationCtx:   ffcontext.NewEvaluationContext(targetingKeyUUID()),
				flagCtx:         flagdef.Context{Service: flagdef.NewService()},
				expectedType:    "float",
				sdkDefaultValue: 0,
			},
			want: model.VariationResult[any]{
				MetadataOwned: false,
				VariationType: "on",
				Failed:        false,
				Reason:        flagdef.ReasonStatic,
				Value:         3.5,
				Cacheable:     true,
				TrackEvents:   true,
				Version:       "",
				ErrorCode:     "",
				ErrorDetails:  "",
				Metadata:      nil,
				SegmentStatus: 0,
			},
			errAssertion: assert.NoError,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := evaluation.Evaluate(
				tt.args.flag,
				tt.args.flagKey,
				tt.args.evaluationCtx,
				tt.args.flagCtx,
				tt.args.expectedType,
				tt.args.sdkDefaultValue,
			)
			tt.errAssertion(t, err)

			if err == nil {
				assert.Equal(t, tt.want, got)
			}
		})
	}
}

func Test_evaluate_typeMisMatch(t *testing.T) {
	t.Parallel()

	targetFlag := &flagdef.InternalFlag{
		Variations: &map[string]*any{
			"on":                  new(any(true)),
			fixtures.VariationOff: new(any(false)),
		},
		DefaultRule: &flagdef.Rule{
			VariationResult: new("on"),
		},
	}
	got, err := evaluation.Evaluate[int](
		targetFlag,
		fixtures.FlagKeyMy,
		ffcontext.NewEvaluationContext(targetingKeyUUID()),
		flagdef.Context{Service: flagdef.NewService()},
		fixtures.IntType,
		42,
	)
	require.Error(t, err)

	want := model.VariationResult[int]{
		MetadataOwned: false,
		VariationType: flagdef.VariationSDKDefault,
		Failed:        true,
		Reason:        flagdef.ReasonError,
		ErrorCode:     flagdef.ErrorCodeTypeMismatch,
		Value:         42,
		TrackEvents:   true,
		Version:       "",
		ErrorDetails:  "",
		Cacheable:     false,
		Metadata:      nil,
		SegmentStatus: 0,
	}
	assert.Equal(t, want, got)
}

// Evaluate hands out the metadata map that the flag shares, EvaluateOwned a copy of it that the caller may write to.
func TestEvaluateOwned_CopiesTheSharedMetadata(t *testing.T) {
	t.Parallel()

	meta := map[string]any{"team": "a"}
	flag := &flagdef.InternalFlag{
		Metadata: &meta,
		Variations: &map[string]*any{
			"on":                  new(any(true)),
			fixtures.VariationOff: new(any(false)),
		},
		DefaultRule: &flagdef.Rule{VariationResult: new("on")},
	}
	svc := flagdef.NewService()
	require.NoError(t, flag.IsValid(svc))

	run := func(owned bool) map[string]any {
		call := evaluation.Evaluate[bool]
		if owned {
			call = evaluation.EvaluateOwned[bool]
		}

		got, err := call(
			flag, fixtures.FlagKeyMy, ffcontext.NewEvaluationContext(targetingKeyUUID()),
			flagdef.Context{Service: svc}, "bool", false,
		)
		require.NoError(t, err)

		return got.Metadata
	}

	shared, shared2 := run(false), run(false)
	owned, owned2 := run(true), run(true)

	assert.Equal(t, meta, shared)
	assert.Equal(t, meta, owned)
	assert.Equal(t, reflect.ValueOf(shared).Pointer(), reflect.ValueOf(shared2).Pointer())
	assert.NotEqual(t, reflect.ValueOf(owned).Pointer(), reflect.ValueOf(shared).Pointer())
	assert.NotEqual(t, reflect.ValueOf(owned).Pointer(), reflect.ValueOf(owned2).Pointer())

	owned["written"] = true

	assert.NotContains(t, run(false), "written")
}

// Evaluate says which metadata maps belong to the result alone, so that the relay writes its keys into them rather than
// into a copy: the map of a flag over the bound of the shared maps, built for the answer; never the map that the flag
// shares, and never what EvaluateOwned hands out (the caller's own map is not the relay's to write).
func TestEvaluate_SaysWhichMetadataBelongsToTheResult(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		keys      int
		owned     bool
		wantOwned bool
	}{
		{name: "shared map", keys: 3, wantOwned: false},
		{name: "map built for the answer", keys: 70, wantOwned: true},
		{name: "library call, shared map (copied for the caller)", keys: 3, owned: true, wantOwned: true},
		{name: "library call, map built for the answer", keys: 70, owned: true, wantOwned: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			meta := map[string]any{}
			for i := range tt.keys {
				meta["k"+strconv.Itoa(i)] = i
			}

			flag := &flagdef.InternalFlag{
				Metadata: &meta,
				Variations: &map[string]*any{
					"on": new(any(true)), fixtures.VariationOff: new(any(false)),
				},
				Rules: &[]flagdef.Rule{{
					Name: new("named"), Query: new(`key eq "` + targetingKeyUUID() + `"`), VariationResult: new("on"),
				}},
				DefaultRule: &flagdef.Rule{VariationResult: new(fixtures.VariationOff)},
			}
			svc := flagdef.NewService()
			require.NoError(t, flag.IsValid(svc))

			call := evaluation.Evaluate[bool]
			if tt.owned {
				call = evaluation.EvaluateOwned[bool]
			}

			got, err := call(
				flag, fixtures.FlagKeyMy, ffcontext.NewEvaluationContext(targetingKeyUUID()),
				flagdef.Context{Service: svc}, "bool", false,
			)
			require.NoError(t, err)
			assert.Equal(t, "named", got.Metadata["evaluatedRuleName"])
			assert.Equal(t, tt.wantOwned, got.MetadataOwned)
		})
	}
}

func targetingKeyUUID() string {
	return testsecret.Decode("ZTIyYTQwZTAtMjhmYS00MTNjLWFlZjgtNGRjNmEyNzU5M2I3")
}
