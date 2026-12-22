package flagdef_test

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// jsonLogicOnOff is a flag that is on for the plan "pro" (JsonLogic) and for the targeting key "user-pro".
func jsonLogicOnOff(t *testing.T, svc *flagdef.Service) *flagdef.InternalFlag {
	t.Helper()

	flg := &flagdef.InternalFlag{
		Variations: &map[string]*any{"on": new(any(true)), variantOff: new(any(false))},
		Rules: &[]flagdef.Rule{
			{Name: new("plan"), Query: new(jsonlogicPlanPro), VariationResult: new("on")},
			{Name: new("key"), Query: new(`{"==": [{"var": "targetingKey"}, "user-pro"]}`), VariationResult: new("on")},
		},
		DefaultRule: &flagdef.Rule{VariationResult: new(variantOff)},
	}
	require.NoError(t, flg.IsValid(svc))

	return flg
}

func TestPreparedContext_JSONLogicDataFollowsTheAttributes(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	flg := jsonLogicOnOff(t, svc)
	flagCtx := flagdef.Context{Service: svc}

	free := func(key string) *flagdef.PreparedContext {
		return flagdef.PrepareContext(
			ffcontext.NewEvaluationContextBuilder(key).AddCustom("plan", "free").Build(), nil)
	}

	tests := []struct {
		run  func(t *testing.T) bool
		name string
		want bool
	}{
		{
			name: "attributes of the request", want: false,
			run: func(*testing.T) bool { return value(flg, free("user-a"), flagCtx) },
		},
		{
			name: "another request does not see the memo of the first", want: true,
			run: func(*testing.T) bool {
				first := free("user-a")
				_ = value(flg, first, flagCtx)

				return value(flg, free("user-pro"), flagCtx)
			},
		},
		{
			name: "a write makes the next evaluation read the new attribute", want: true,
			run: func(*testing.T) bool {
				prepared := free("user-a")
				_ = value(flg, prepared, flagCtx)
				prepared.AddCustomAttribute("plan", "pro")

				return value(flg, prepared, flagCtx)
			},
		},
		{
			name: "a fork keeps the memo of the original apart", want: false,
			run: func(*testing.T) bool {
				prepared := free("user-a")
				_ = value(flg, prepared, flagCtx)
				fork := prepared.Fork()
				fork.AddCustomAttribute("plan", "pro")
				_ = value(flg, fork, flagCtx)

				return value(flg, prepared, flagCtx)
			},
		},
		{
			name: "a value that is not JSON-like is read through the encoding", want: true,
			run: func(*testing.T) bool {
				prepared := flagdef.PrepareContext(ffcontext.NewEvaluationContextBuilder("user-a").
					AddCustom("plan", "pro").AddCustom("opaque", struct{ A int }{A: 1}).Build(), nil)

				return value(flg, prepared, flagCtx)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.run(t))
		})
	}
}

func value(flg *flagdef.InternalFlag, ctx ffcontext.Context, flagCtx flagdef.Context) bool {
	got, _ := flg.Value("flag", ctx, flagCtx)
	//nolint:errcheck // optional type assertion in test fake or helper
	on, _ := got.(bool)

	return on
}

// The flags of a request read the memo of its prepared context concurrently.
func TestPreparedContext_JSONLogicDataIsSafeForConcurrentFlags(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	flg := jsonLogicOnOff(t, svc)
	prepared := flagdef.PrepareContext(
		ffcontext.NewEvaluationContextBuilder("user-a").AddCustom("plan", "pro").Build(), nil)

	var wg sync.WaitGroup

	for range 16 {
		wg.Go(func() {
			for range 50 {
				assert.True(t, value(flg, prepared, flagdef.Context{Service: svc}))
			}
		})
	}

	wg.Wait()
}
