package flagdef_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// A fork of a prepared context gives the flags the answers of a fresh one, for nested attributes too.
func TestPreparedContext_ForkEqualsFresh(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	t.Cleanup(svc.Close)

	queries := []string{
		`user.team.title eq "core"`,
		`user.team.title eq "other"`,
		`plan eq "pro" and user.level gt 3`,
		`targetingKey eq "user-1"`,
		`{"==": [{"var": "user.team.title"}, "core"]}`,
		`{"==": [{"var": "targetingKey"}, "user-1"]}`,
	}

	newContext := func() ffcontext.Context {
		return ffcontext.NewEvaluationContextBuilder("user-1").
			AddCustom(planAttr, proPlan).
			AddCustom("user", map[string]any{"level": 5, "team": map[string]any{"title": "core"}}).
			Build()
	}

	for _, query := range queries {
		t.Run(query, func(t *testing.T) {
			t.Parallel()

			flag := queryFlag(t, svc, query)
			flagCtx := flagdef.Context{Service: svc}

			fresh, _ := flag.Value("f", flagdef.PrepareContext(newContext(), nil), flagCtx)

			parent := flagdef.PrepareContext(newContext(), map[string]any{envAttr: prodEnv})
			_, _ = flag.Value("f", parent, flagCtx) // the parent was read before the fork

			forked, _ := flag.Value("f", parent.Fork(), flagCtx)
			assert.Equal(t, fresh, forked)

			written := parent.Fork()
			written.AddCustomAttribute("extra", "x")

			got, _ := flag.Value("f", written, flagCtx)
			assert.Equal(t, fresh, got, "a write on the fork keeps the attributes it had")
		})
	}
}

// A change that the caller makes to its attribute map after Fork: the fork reads the map in place, so it shows
// through. The code before the attributes were read in place answered true here (it kept a copy made at the first
// read); a caller must not change the map of a context it has prepared, see [flagdef.PreparedContext.GetCustom].
func TestPreparedContext_ForkAfterCallerChange(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	t.Cleanup(svc.Close)

	tests := []struct {
		name  string
		query string
	}{
		{name: "query", query: nikunjyPlanPro},
		{name: "json logic", query: jsonlogicPlanPro},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			request := ffcontext.NewEvaluationContextBuilder("user-1").AddCustom(planAttr, proPlan).Build()
			flag := queryFlag(t, svc, tt.query)
			flagCtx := flagdef.Context{Service: svc}

			parent := flagdef.PrepareContext(request, nil)
			forked := parent.Fork()

			request.GetCustom()[planAttr] = planFree // the caller changes its map after the fork

			value, _ := flag.Value("f", forked, flagCtx)
			require.NotNil(t, value)
			assert.Equal(t, false, value)
		})
	}
}
