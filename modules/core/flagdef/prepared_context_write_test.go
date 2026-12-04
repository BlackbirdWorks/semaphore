package flagdef_test

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const (
	addedAttr = "added"
	addedVal  = "late"
	devEnv    = "dev"
)

// newRequest is a request context with a plan, an enrichment with an environment, and the prepared value of both.
func newRequest() (ffcontext.EvaluationContext, *flagdef.PreparedContext) {
	request := ffcontext.NewEvaluationContextBuilder("user-1").AddCustom(planAttr, proPlan).Build()

	return request, flagdef.PrepareContext(request, map[string]any{envAttr: prodEnv})
}

// AddCustomAttribute works on a prepared context, as it does on every context: the write is seen by the reads and by
// the evaluations through the same value, and it changes neither the prepared data nor the context of the caller.
func TestPreparedContext_AddCustomAttribute(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	t.Cleanup(svc.Close)

	tests := []struct {
		write         map[string]any
		name          string
		query         string
		wantAnonymous bool
		wantMatch     bool
		wantReserved  bool
	}{
		{
			name:      "an attribute no rule reads",
			write:     map[string]any{addedAttr: addedVal},
			query:     nikunjyPlanPro,
			wantMatch: true,
		},
		{
			name:      "an attribute that a rule reads",
			write:     map[string]any{addedAttr: addedVal},
			query:     addedAttr + ` eq "late"`,
			wantMatch: true,
		},
		{
			name:      "the write wins over the request",
			write:     map[string]any{planAttr: "free"},
			query:     nikunjyPlanFree,
			wantMatch: true,
		},
		{
			name:      "the write wins over the enrichment",
			write:     map[string]any{envAttr: devEnv},
			query:     `env eq "dev"`,
			wantMatch: true,
		},
		{
			name: "the old value is gone", write: map[string]any{planAttr: "free"}, query: nikunjyPlanPro,
		},
		{
			name: "two writes", write: map[string]any{addedAttr: addedVal, "second": 2},
			query: addedAttr + ` eq "late" and second eq 2`, wantMatch: true,
		},
		{name: "an empty name is ignored", write: map[string]any{"": "x"}, query: nikunjyPlanPro, wantMatch: true},
		{
			name: "the anonymous attribute", write: map[string]any{"anonymous": true}, query: `anonymous eq true`,
			wantAnonymous: true, wantMatch: true,
		},
		{
			name: "the reserved attribute",
			write: map[string]any{
				ffcontext.ReservedKey: map[string]any{"currentDateTime": "2026-01-02T03:04:05Z"},
			},
			query:        nikunjyPlanPro,
			wantReserved: true, wantMatch: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			request, prepared := newRequest()
			requestBefore := map[string]any{planAttr: proPlan}

			for name, value := range tt.write {
				prepared.AddCustomAttribute(name, value)
			}

			flag := queryFlag(t, svc, tt.query)
			value, _ := flag.Value("f", prepared, flagdef.Context{Service: svc})
			assert.Equal(t, tt.wantMatch, value)

			for name, want := range tt.write {
				if name == "" {
					assert.NotContains(t, prepared.GetCustom(), name)

					continue
				}

				assert.Equal(t, want, prepared.GetCustom()[name], "GetCustom sees the write")

				got, ok := prepared.Attribute([]string{name})
				assert.True(t, ok)
				assert.Equal(t, want, got, "Attribute sees the write")
			}

			assert.Equal(t, tt.wantAnonymous, prepared.IsAnonymous())
			assert.Equal(t, tt.wantReserved, prepared.ExtractProtectedFields().CurrentDateTime != nil)
			assert.Equal(t, "user-1", prepared.GetKey())
			assert.Equal(t, requestBefore, request.GetCustom(), "the context of the caller is not changed")
		})
	}
}

// A fork has a copy of the attributes of its own: a flag evaluated with the fork sees the write, a flag evaluated with
// the value that it was forked from does not (the prepared data that the flags of a request share never changes).
func TestPreparedContext_Fork(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	t.Cleanup(svc.Close)

	sees := queryFlag(t, svc, addedAttr+` eq "late"`)
	jsonLogic := queryFlag(t, svc, `{"==": [{"var": "`+addedAttr+`"}, "late"]}`)

	tests := []struct {
		prepare func(*flagdef.PreparedContext)
		name    string
	}{
		{name: "from a value with no write", prepare: func(*flagdef.PreparedContext) {}},
		{
			name:    "from a value with a write",
			prepare: func(p *flagdef.PreparedContext) { p.AddCustomAttribute("before", 1) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, shared := newRequest()
			tt.prepare(shared)

			forked := shared.Fork()
			forked.AddCustomAttribute(addedAttr, addedVal)

			for _, flag := range []*flagdef.InternalFlag{sees, jsonLogic} {
				value, _ := flag.Value("fork", forked, flagdef.Context{Service: svc})
				assert.Equal(t, true, value, "the fork sees its write")

				value, _ = flag.Value("shared", shared, flagdef.Context{Service: svc})
				assert.Equal(t, false, value, "the shared value does not")
			}

			assert.NotContains(t, shared.GetCustom(), addedAttr)
			assert.Equal(t, shared.GetKey(), forked.GetKey())

			again := shared.Fork()
			assert.NotContains(t, again.GetCustom(), addedAttr, "another fork does not see it either")

			// a write on the shared value after the fork is not seen by the fork
			shared.AddCustomAttribute("later", true)
			assert.NotContains(t, forked.GetCustom(), "later")
		})
	}
}

// The flags of a request are evaluated at the same time while a writer adds attributes to its own fork, and to the
// shared value: the reads and the writes do not race (run with -race), and a fork never leaks into the others.
func TestPreparedContext_ConcurrentWrites(t *testing.T) {
	t.Parallel()

	svc := flagdef.NewService()
	t.Cleanup(svc.Close)

	_, shared := newRequest()
	flags := []*flagdef.InternalFlag{
		queryFlag(t, svc, nikunjyPlanPro),
		queryFlag(t, svc, `{"==": [{"var": "env"}, "prod"]}`),
	}

	runParallel(200, func(i int) {
		forked := shared.Fork()
		forked.AddCustomAttribute(addedAttr, i)

		for _, flag := range flags {
			value, _ := flag.Value("f", forked, flagdef.Context{Service: svc})
			assert.Equal(t, true, value)
		}

		got, ok := forked.Attribute([]string{addedAttr})
		assert.True(t, ok)
		assert.Equal(t, i, got)

		value, _ := flags[0].Value("f", shared, flagdef.Context{Service: svc})
		assert.Equal(t, true, value)
		assert.NotContains(t, shared.GetCustom(), addedAttr)
	})

	// half of the goroutines write the key n of ONE value, the other half evaluate flags whose rules read it
	reads := []*flagdef.InternalFlag{
		queryFlag(t, svc, `n ge 0 or plan eq "pro"`),
		queryFlag(t, svc, `{"or": [{">=": [{"var": "n"}, 0]}, {"==": [{"var": "plan"}, "pro"]}]}`),
	}

	runParallel(200, func(i int) {
		if i%2 == 0 {
			shared.AddCustomAttribute("n", i)

			return
		}

		for _, flag := range reads {
			value, _ := flag.Value("f", shared, flagdef.Context{Service: svc})
			assert.Equal(t, true, value, "the plan is pro whatever n is")
		}
	})

	// the same on forks: a fork writes n, and the rule that reads it sees the write of its own fork only
	onlyN := []*flagdef.InternalFlag{
		queryFlag(t, svc, `n ge 0`),
		queryFlag(t, svc, `{">=": [{"var": "n"}, 0]}`),
	}

	forkBase := shared.Fork()

	runParallel(200, func(i int) {
		forked := forkBase.Fork()
		if i%2 == 0 {
			forked.AddCustomAttribute("n", i)
		}

		for _, flag := range onlyN {
			value, _ := flag.Value("f", forked, flagdef.Context{Service: svc})
			assert.Equal(t, true, value, "n was written before the fork (the shared value has it) or by this fork")
		}
	})
}

// A prepared context made from a prepared context that has a write keeps the write.
func TestPrepareContext_KeepsTheWrites(t *testing.T) {
	t.Parallel()

	_, shared := newRequest()
	shared.AddCustomAttribute(addedAttr, addedVal)

	again := flagdef.PrepareContext(shared, map[string]any{envAttr: devEnv})

	assert.Equal(t, addedVal, again.GetCustom()[addedAttr])
	assert.Equal(t, devEnv, again.GetCustom()[envAttr])
	assert.Equal(t, prodEnv, shared.GetCustom()[envAttr])

	require.NotSame(t, shared, again)
}

// AddCustomAttribute works on every implementation of the context: the write is visible through the same value.
func TestContext_AddCustomAttribute_EveryImplementation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		newCtx func() ffcontext.Context
		name   string
	}{
		{name: "evaluation context", newCtx: func() ffcontext.Context { return ffcontext.NewEvaluationContext("u") }},
		{
			name: "enriched context",
			newCtx: func() ffcontext.Context {
				return flagdef.NewEnrichedContext(ffcontext.NewEvaluationContext("u"), map[string]any{envAttr: prodEnv})
			},
		},
		{
			name: "prepared context",
			newCtx: func() ffcontext.Context {
				return flagdef.PrepareContext(ffcontext.NewEvaluationContext("u"), map[string]any{envAttr: prodEnv})
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := tt.newCtx()
			ctx.AddCustomAttribute(addedAttr, addedVal)

			assert.Equal(t, addedVal, ctx.GetCustom()[addedAttr])
		})
	}
}

// A fork made while another goroutine writes to the source sees ONE state: its attributes hold a key if and only if its
// query map does (run with -race). Each round releases the fork and the write at the same moment, many rounds.
func TestPreparedContext_Fork_WhileWriting(t *testing.T) {
	t.Parallel()

	const rounds = 20000

	torn := 0

	for range rounds {
		_, shared := newRequest()
		gate := make(chan struct{})

		var (
			wg     sync.WaitGroup
			forked *flagdef.PreparedContext
		)

		wg.Go(func() {
			<-gate
			shared.AddCustomAttribute("x", 1)
		})

		wg.Go(func() {
			<-gate

			forked = shared.Fork()
		})

		close(gate)
		wg.Wait()

		_, inCustom := forked.GetCustom()["x"]
		got, _ := forked.Attribute([]string{"x"})

		if inCustom != (got != nil) {
			torn++
		}
	}

	assert.Zero(t, torn, "forks whose two views disagree")
}
