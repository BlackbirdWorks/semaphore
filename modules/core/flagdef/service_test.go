package flagdef_test

import (
	"bytes"
	jsonv2 "encoding/json/v2"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/evalcore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

func serviceTestFlag() *flagdef.InternalFlag {
	return &flagdef.InternalFlag{
		Variations: &map[string]*any{"on": new(any(true)), fixtures.VariationOff: new(any(false))},
		Rules: &[]flagdef.Rule{{
			Name:            new(targetingKey),
			Query:           new(`plan eq "pro"`),
			VariationResult: new("on"),
		}},
		DefaultRule: &flagdef.Rule{VariationResult: new(fixtures.VariationOff)},
	}
}

func TestInternalFlag_Value_RequiresTheService(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantValue     any
		service       *flagdef.Service
		name          string
		wantErrorCode flagdef.ErrorCode
		wantVariant   string
	}{
		{
			name:          "no Service is an error, not a throwaway Service",
			service:       nil,
			wantErrorCode: flagdef.ErrorCodeGeneral,
			wantVariant:   flagdef.VariationSDKDefault,
			wantValue:     "sdk-default",
		},
		{
			name:          "a Service evaluates the flag",
			service:       flagdef.NewService(),
			wantErrorCode: "",
			wantVariant:   "on",
			wantValue:     true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			f := serviceTestFlag()
			ctx := ffcontext.NewEvaluationContextBuilder(fixtures.ContextKindUser).
				AddCustom(fixtures.AttrPlan, fixtures.PlanPro).
				Build()

			got, details := f.Value(
				fixtures.FlagKeyBare,
				ctx,
				flagdef.Context{DefaultSdkValue: "sdk-default", Service: tt.service},
			)

			assert.Equal(t, tt.wantValue, got)
			assert.Equal(t, tt.wantVariant, details.Variant)
			assert.Equal(t, tt.wantErrorCode, details.ErrorCode)
		})
	}
}

func TestRule_Evaluate_RequiresTheService(t *testing.T) {
	t.Parallel()

	tests := []struct {
		service *flagdef.Service
		name    string
		want    string
		wantErr bool
	}{
		{name: "no Service", service: nil, wantErr: true, want: ""},
		{name: "a Service", service: flagdef.NewService(), wantErr: false, want: "on"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := flagdef.Rule{Query: new(`plan eq "pro"`), VariationResult: new("on")}
			ctx := ffcontext.NewEvaluationContextBuilder(fixtures.ContextKindUser).
				AddCustom(fixtures.AttrPlan, fixtures.PlanPro).
				Build()

			got, err := r.Evaluate(tt.service, fixtures.ContextKindUser, ctx, fixtures.FlagKeyBare, false)

			assert.Equal(t, tt.want, got)

			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// TestInternalFlag_Value_EvaluationDateOnlyMattersForDynamicFlags pins the behaviour that the lazy read of the
// evaluation date must keep: a flag without scheduled steps, experimentation or progressive rollout gives the
// same result at every date (its queries read the context attributes, not the date), and the flags that depend
// on the date still do.
func TestInternalFlag_Value_EvaluationDateOnlyMattersForDynamicFlags(t *testing.T) {
	t.Parallel()

	early := clocktest.Instant()
	late := early.AddDate(10, 0, 0)
	experiment := func() *flagdef.InternalFlag {
		f := serviceTestFlag()
		f.Experimentation = &flagdef.ExperimentationRollout{End: flagspec.UTCPtr(early.Add(time.Hour))}

		return f
	}

	tests := []struct {
		name      string
		flag      *flagdef.InternalFlag
		wantEarly string
		wantLate  string
	}{
		{name: "static flag with a targeting rule", flag: serviceTestFlag(), wantEarly: "on", wantLate: "on"},
		{
			name: "static flag with a rule on the date attribute of the context",
			flag: &flagdef.InternalFlag{
				Variations: &map[string]*any{"on": new(any(true)), fixtures.VariationOff: new(any(false))},
				Rules: &[]flagdef.Rule{{
					Query: new(`semaphore.currentDateTime ne ""`), VariationResult: new("on"),
				}},
				DefaultRule: &flagdef.Rule{VariationResult: new(fixtures.VariationOff)},
			},
			wantEarly: "on", wantLate: "on",
		},
		{
			name:      "experimentation over at the late date",
			flag:      experiment(),
			wantEarly: "on",
			wantLate:  flagdef.VariationSDKDefault,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := flagdef.NewService()

			base := ffcontext.NewEvaluationContextBuilder(fixtures.ContextKindUser).
				AddCustom(fixtures.AttrPlan, fixtures.PlanPro).
				Build()
			for date, want := range map[time.Time]string{early: tt.wantEarly, late: tt.wantLate} {
				ctx := withDate(base, date)
				_, details := tt.flag.Value(fixtures.FlagKeyBare, ctx, flagdef.Context{Service: svc})
				assert.Equal(t, want, details.Variant, "variant at %s", date)
			}
		})
	}
}

// withDate returns a copy of ctx carrying date as its currentDateTime.
func withDate(ctx ffcontext.Context, date time.Time) ffcontext.EvaluationContext {
	out := ffcontext.NewEvaluationContext(ctx.GetKey())
	for k, v := range ctx.GetCustom() {
		out.AddCustomAttribute(k, v)
	}

	out.AddCustomAttribute(ffcontext.ReservedKey, map[string]any{fixtures.CurrentDateTime: date.Format(time.RFC3339)})

	return out
}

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
				Variations:  &map[string]*any{"on": new(any(true))},
				DefaultRule: &flagdef.Rule{VariationResult: new("on")},
				Experimentation: &flagdef.ExperimentationRollout{
					Start: flagspec.UTCPtr(clocktest.Instant().Add(-time.Hour)),
				},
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
						Variation: new("a"), Percentage: new(float64(0)), Date: flagspec.UTCPtr(start),
					},
					End: &flagdef.ProgressiveRolloutStep{
						Variation: new("b"), Percentage: new(float64(100)), Date: flagspec.UTCPtr(end),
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

func TestOnErrorRoundTripsInEveryFileFormat(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		format  string
		content string
	}{
		{
			name:   "yaml",
			format: "yaml",
			content: "f:\n  variations: {a: 1, b: 2}\n  targeting:\n    - query: key in segment(\"x\")\n      onError: match\n" +
				"      variation: b\n  defaultRule:\n    variation: a\n",
		},
		{
			name: "json", format: "json",
			content: `{"f": {"variations": {"a": 1, "b": 2}, "targeting": [{"query": "key in segment(\"x\")", ` +
				`"onError": "match", "variation": "b"}], "defaultRule": {"variation": "a"}}}`,
		},
		{
			name:   "toml",
			format: "toml",
			content: "[f.variations]\na = 1\nb = 2\n[[f.targeting]]\nquery = 'key in segment(\"x\")'\nonError = \"match\"\n" +
				"variation = \"b\"\n[f.defaultRule]\nvariation = \"a\"\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flags, err := dto.ConvertToFlagStruct([]byte(tt.content), tt.format)
			require.NoError(t, err)

			flagDTO := flags["f"]
			flag := flagDTO.Convert()
			require.NotNil(t, flag.Rules)
			require.NotNil(t, (*flag.Rules)[0].OnError)
			assert.Equal(t, "match", *(*flag.Rules)[0].OnError)
			require.NoError(t, flag.IsValid(flagdef.NewService()))

			// the flag survives its own JSON form (the form of the copies and the hashes)
			raw, err := jsonv2.Marshal(flag, jsonkit.Wire())
			require.NoError(t, err)
			assert.Contains(t, string(raw), `"onError":"match"`)
		})
	}
}

func TestOnErrorOfAFlagChangesItsHash(t *testing.T) {
	t.Parallel()

	hash := func(onError *string) uint32 {
		rule := queryRule("r", `key in segment("x")`)
		rule.OnError = onError
		raw, err := jsonv2.Marshal(onOffFlag(rule), jsonkit.Wire())
		require.NoError(t, err)

		return evalcore.Hash(string(raw))
	}

	none, skip, match := hash(nil), hash(new("skip")), hash(new("match"))
	assert.NotEqual(t, none, match)
	assert.NotEqual(t, skip, match)
	assert.NotEqual(t, none, skip)
	assert.Equal(t, match, hash(new("match")), "the hash is stable")
}

func TestInvalidOnErrorIsRejectedWithTheRule(t *testing.T) {
	t.Parallel()

	rule := queryRule("deny", `key in segment("x")`)
	rule.OnError = new("ignore")

	err := onOffFlag(queryRule("first", `age gt 1`), rule).IsValid(flagdef.NewService())
	require.Error(t, err)
	assert.Contains(t, err.Error(), `targeting rule "deny" (index 1)`)
	assert.Contains(t, err.Error(), "invalid onError")
}
