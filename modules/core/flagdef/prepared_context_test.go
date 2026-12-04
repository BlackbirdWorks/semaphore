package flagdef_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const (
	leakAttr   = "leak"
	leakVal    = "from-another-flag"
	envAttr    = "env"
	keyAttr    = "key"
	nestedAttr = "nested"
	planAttr   = "plan"
	proPlan    = "pro"
	prodEnv    = "prod"
)

// queryFlag is a flag with one rule: the variation is "on" (true) when the query matches.
func queryFlag(t *testing.T, svc *flagdef.Service, query string) *flagdef.InternalFlag {
	t.Helper()

	flag := &flagdef.InternalFlag{
		Variations: &map[string]*any{
			"on":       new(any(true)),
			variantOff: new(any(false)),
		},
		Rules:       &[]flagdef.Rule{{Query: new(query), VariationResult: new("on")}},
		DefaultRule: &flagdef.Rule{VariationResult: new(variantOff)},
	}
	require.NoError(t, flag.IsValid(svc))

	return flag
}

// The prepared context is shared by the flags of a request. What a flag adds for itself (its own enrichment) must
// never reach the flags evaluated after it, and no evaluation writes into the shared map.
func TestPreparedContext_FlagsDoNotWriteTheSharedMap(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	t.Cleanup(svc.Close)

	request := ffcontext.NewEvaluationContextBuilder("user-1").AddCustom(planAttr, proPlan).Build()
	shared := map[string]any{envAttr: prodEnv}
	prepared := flagdef.PrepareContext(request, shared)

	sees := queryFlag(t, svc, leakAttr+` eq "`+leakVal+`"`)
	seesJSONLogic := queryFlag(t, svc, `{"==": [{"var": "`+leakAttr+`"}, "`+leakVal+`"]}`)
	plan := queryFlag(t, svc, `plan eq "pro" and env eq "prod"`)

	// the flag that adds a key for itself, evaluated first
	own := flagdef.Context{
		Service:                     svc,
		EvaluationContextEnrichment: map[string]any{leakAttr: leakVal},
	}
	value, _ := sees.Value("first", prepared, own)
	assert.Equal(t, true, value, "the flag sees the key it added")

	absent, ok := prepared.Attribute([]string{leakAttr})
	assert.True(t, ok)
	assert.Nil(t, absent, "the key of the first flag is not in the shared map")

	for _, flag := range []*flagdef.InternalFlag{sees, seesJSONLogic} {
		value, _ = flag.Value("later", prepared, flagdef.Context{Service: svc})
		assert.Equal(t, false, value, "a later flag does not see the key of an earlier one")
	}

	value, _ = plan.Value("plan", prepared, flagdef.Context{Service: svc})
	assert.Equal(t, true, value, "the enrichment and the request are in the shared map")

	// the map the flags read is the one that was built from the request and the enrichment, and nothing else
	for path, want := range map[string]any{
		planAttr: proPlan, envAttr: prodEnv, keyAttr: "user-1", "targetingKey": "user-1",
	} {
		got, found := prepared.Attribute([]string{path})
		assert.True(t, found)
		assert.Equal(t, want, got, path)
	}

	assert.Equal(t, map[string]any{envAttr: prodEnv}, shared, "the enrichment of the caller is not modified")
	assert.Equal(t, map[string]any{planAttr: proPlan}, request.GetCustom(), "the context of the caller is not modified")
}

// The flags of a request may be evaluated at the same time: the shared value is only read (run with -race).
func TestPreparedContext_ConcurrentFlags(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	t.Cleanup(svc.Close)

	prepared := flagdef.PrepareContext(
		ffcontext.NewEvaluationContextBuilder("user-1").AddCustom(planAttr, proPlan).Build(),
		map[string]any{envAttr: prodEnv},
	)

	flags := []*flagdef.InternalFlag{
		queryFlag(t, svc, `plan eq "pro"`),
		queryFlag(t, svc, `env eq "prod" and targetingKey eq "user-1"`),
		queryFlag(t, svc, `{"and": [{"==": [{"var": "plan"}, "pro"]}, {"==": [{"var": "env"}, "prod"]}]}`),
		queryFlag(t, svc, `plan eq "free"`),
	}
	want := []bool{true, true, true, false}

	runParallel(200, func(i int) {
		idx := i % len(flags)
		value, _ := flags[idx].Value("f", prepared, flagdef.Context{Service: svc})
		assert.Equal(t, want[idx], value)
	})
}

// A prepared context gives the flags the answer that the plain context and the per-flag enrichment give.
func TestPreparedContext_SameAsPerFlagEnrichment(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	t.Cleanup(svc.Close)

	enrichment := map[string]any{envAttr: prodEnv, "plan": "enterprise"}

	tests := []struct {
		request ffcontext.Context
		name    string
		query   string
	}{
		{
			name:    "enrichment wins over the request",
			request: ffcontext.NewEvaluationContextBuilder("u").AddCustom("plan", "free").Build(),
			query:   `plan eq "enterprise"`,
		},
		{
			name:    "attribute of the request",
			request: ffcontext.NewEvaluationContextBuilder("u").AddCustom("beta", true).Build(),
			query:   `beta eq true and env eq "prod"`,
		},
		{name: "nil request", request: nil, query: `env eq "prod"`},
		{
			name:    "anonymous by the enrichment",
			request: ffcontext.NewEvaluationContext("u"),
			query:   `anonymous eq false`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flag := queryFlag(t, svc, tt.query)

			want, wantDetails := flag.Value("f", tt.request, flagdef.Context{
				Service: svc, EvaluationContextEnrichment: enrichment,
			})
			got, gotDetails := flag.Value(
				"f",
				flagdef.PrepareContext(tt.request, enrichment),
				flagdef.Context{Service: svc},
			)

			assert.Equal(t, want, got)
			assert.Equal(t, wantDetails, gotDetails)
		})
	}
}

func TestPreparedContext_Methods(t *testing.T) {
	t.Parallel()

	prepared := flagdef.PrepareContext(
		ffcontext.NewEvaluationContextBuilder("user-1").AddCustom(nestedAttr, map[string]any{"id": "x"}).Build(),
		map[string]any{"anonymous": true},
	)

	assert.Equal(t, "user-1", prepared.GetKey())
	assert.True(t, prepared.IsAnonymous())
	assert.Contains(t, prepared.GetCustom(), nestedAttr)
	assert.Nil(t, prepared.ExtractProtectedFields().CurrentDateTime)

	prepared.AddCustomAttribute("added", "late")
	assert.NotContains(t, prepared.GetCustom(), "added", "a prepared context never changes")

	tests := []struct {
		want   any
		name   string
		path   []string
		wantOK bool
	}{
		{name: nestedAttr, path: []string{nestedAttr, "id"}, want: "x", wantOK: true},
		{name: "absent", path: []string{"absent"}, want: nil, wantOK: true},
		{name: "through a scalar", path: []string{keyAttr, "deeper"}, want: nil, wantOK: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, ok := prepared.Attribute(tt.path)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.want, got)
		})
	}

	assert.Same(t, prepared, flagdef.PrepareContext(prepared, nil), "a prepared context is not prepared again")
	assert.NotSame(t, prepared, flagdef.PrepareContext(prepared, map[string]any{"a": 1}))
	assert.Empty(t, flagdef.PrepareContext(nil, nil).GetKey())
}
