package flagdef_test

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const legacyName = "legacy name"

// newFlagWithQueries returns a flag whose rules have the queries, all with the variation "on".
func newFlagWithQueries(queries ...string) *flagdef.InternalFlag {
	rules := make([]flagdef.Rule, len(queries))
	for i, q := range queries {
		rules[i] = flagdef.Rule{Name: new("rule-" + strings.Repeat("x", i)), Query: new(q), VariationResult: new("on")}
	}

	return &flagdef.InternalFlag{
		Variations:  &map[string]*any{"on": new(any(true))},
		Rules:       &rules,
		DefaultRule: &flagdef.Rule{VariationResult: new("on")},
	}
}

func TestService_Close(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		query string
		// wantEvaluated is the variation of the rule after Close, empty when the rule does not apply
		wantEvaluated string
		nilService    bool
	}{
		{name: "a nikunjy query", query: nikunjyPlanPro, wantEvaluated: "on"},
		{
			name: "a short json logic query", query: `{"==": [{"var": "plan"}, "pro"]}`,
			wantEvaluated: "on",
		},
		{name: "a service that is nil", query: nikunjyPlanPro, nilService: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if tt.nilService {
				var nilSvc *flagdef.Service

				assert.NotPanics(t, nilSvc.Close)

				return
			}

			svc := flagdef.NewService()

			flg := newFlagWithQueries(tt.query)
			require.NoError(t, flg.IsValid(svc))

			ctx := ffcontext.NewEvaluationContextBuilder(fixtures.ContextKindUser).
				AddCustom(fixtures.AttrPlan, fixtures.PlanPro).
				Build()
			rule := &(*flg.Rules)[0]

			got, err := rule.Evaluate(svc, fixtures.ContextKindUser, ctx, fixtures.FlagKeyBare, false)
			require.NoError(t, err)
			assert.Equal(t, "on", got)

			svc.Close()

			// still usable after Close: it rebuilds what it needs
			got, err = rule.Evaluate(svc, fixtures.ContextKindUser, ctx, fixtures.FlagKeyBare, false)
			require.NoError(t, err)
			assert.Equal(t, tt.wantEvaluated, got)
		})
	}
}

func TestService_LegacyAttributeIsReportedOncePerService(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		attribute    string
		evaluations  int
		wantWarnings int
	}{
		{
			name:         "legacy attribute, several evaluations",
			evaluations:  3,
			attribute:    ffcontext.LegacyReservedKey,
			wantWarnings: 1,
		},
		{name: "current attribute", evaluations: 3, attribute: ffcontext.ReservedKey, wantWarnings: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var buf bytes.Buffer

			svc := flagdef.NewService(flagdef.WithLogger(slog.New(slog.NewTextHandler(&buf, nil))))
			flg := &flagdef.InternalFlag{
				Variations:      &map[string]*any{"on": new(any(true))},
				DefaultRule:     &flagdef.Rule{VariationResult: new("on")},
				Experimentation: &flagdef.ExperimentationRollout{Start: new(clocktest.Instant().Add(-time.Hour))},
			}
			ctx := ffcontext.NewEvaluationContext(fixtures.ContextKindUser)
			ctx.AddCustomAttribute(
				tt.attribute,
				map[string]any{fixtures.CurrentDateTime: clocktest.Instant().Format(time.RFC3339)},
			)

			for range tt.evaluations {
				_, details := flg.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
				require.Empty(t, details.ErrorCode)
			}

			assert.Equal(t, tt.wantWarnings, strings.Count(buf.String(), legacyName))
			// another Service has its own warn-once state
			other := flagdef.NewService(flagdef.WithLogger(slog.New(slog.NewTextHandler(&buf, nil))))
			_, _ = flg.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: other})

			assert.Equal(t, 2*tt.wantWarnings, strings.Count(buf.String(), legacyName))
		})
	}
}

func TestService_LoggerReceivesTheEvaluationErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		logger     *slog.Logger
		name       string
		wantLogged bool
	}{
		{name: "with a logger", logger: nil, wantLogged: true},
		{name: "without a logger nothing is logged", logger: slog.New(slog.DiscardHandler), wantLogged: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var buf bytes.Buffer

			opt := flagdef.WithLogger(slog.New(slog.NewTextHandler(&buf, nil)))
			if tt.logger != nil {
				opt = flagdef.WithLogger(tt.logger)
			}

			svc := flagdef.NewService(opt)
			// a nikunjy query that does not parse is logged by the evaluation
			r := flagdef.Rule{Query: new(`plan eq`), VariationResult: new("on")}
			_, err := r.Evaluate(
				svc,
				fixtures.ContextKindUser,
				ffcontext.NewEvaluationContext(fixtures.ContextKindUser),
				fixtures.FlagKeyBare,
				false,
			)
			require.Error(t, err)

			assert.Equal(t, tt.wantLogged, buf.Len() > 0)
		})
	}
}

func TestService_ProgressiveRolloutReportsTheLegacyAttributeOnce(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		evaluations  int
		wantWarnings int
	}{
		{name: "one evaluation", evaluations: 1, wantWarnings: 1},
		{name: "many evaluations", evaluations: 5, wantWarnings: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var buf bytes.Buffer

			svc := flagdef.NewService(flagdef.WithLogger(slog.New(slog.NewTextHandler(&buf, nil))))
			start, end := clocktest.Instant().Add(-time.Hour), clocktest.Instant().Add(time.Hour)
			flg := &flagdef.InternalFlag{
				Variations: &map[string]*any{"a": new(any(true)), "b": new(any(false))},
				DefaultRule: &flagdef.Rule{ProgressiveRollout: &flagdef.ProgressiveRollout{
					Initial: &flagdef.ProgressiveRolloutStep{
						Variation: new("a"), Percentage: new(float64(0)), Date: &start,
					},
					End: &flagdef.ProgressiveRolloutStep{
						Variation: new("b"), Percentage: new(float64(100)), Date: &end,
					},
				}},
			}
			ctx := ffcontext.NewEvaluationContext(fixtures.ContextKindUser)
			ctx.AddCustomAttribute(ffcontext.LegacyReservedKey, map[string]any{
				fixtures.CurrentDateTime: clocktest.Instant().Format(time.RFC3339),
			})

			for range tt.evaluations {
				_, details := flg.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
				require.Empty(t, details.ErrorCode)
			}

			assert.Equal(t, tt.wantWarnings, strings.Count(buf.String(), legacyName))
		})
	}
}
