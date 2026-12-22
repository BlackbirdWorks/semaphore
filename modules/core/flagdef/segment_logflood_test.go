package flagdef_test

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

const (
	logNikunjyError   = "error while evaluating the nikunjy query"
	logJSONLogicError = "error while evaluating the jsonlogic query"
	logSegmentFailed  = "segment lookup failed"
)

// leavingProvider is a store that the client leaves during the call: the request ends while the call runs, and the call
// fails with the end of the request.
type leavingProvider struct {
	segment.NoCapabilities

	leave context.CancelFunc
}

// panicCapsProvider is a provider whose Capabilities panics: the one method of a provider that no call recovers.
type panicCapsProvider struct{}

func (p leavingProvider) Contains(ctx context.Context, _ []segment.Lookup) error {
	p.leave()

	return fmt.Errorf("the store call: %w", ctx.Err())
}

// A request that ends during a call to the store is not a failure of the store: no line, whatever the format.
func TestQueryContext_LookupSegments_RequestEndsDuringTheCall(t *testing.T) {
	t.Parallel()

	for format, query := range map[string]string{formatNikunjy: nikunjyInclude, formatJSON: jsonInclude} {
		t.Run(format, func(t *testing.T) {
			t.Parallel()

			var buf syncBuffer

			svc := flagdef.NewService(flagdef.WithLogger(slog.New(slog.NewTextHandler(&buf, nil))))
			flag := onOffFlag(queryRule("r", query))
			require.NoError(t, flag.IsValid(svc))

			reqCtx, leave := context.WithCancel(context.Background())
			defer leave()

			_, details := flag.Value(
				"f",
				ffcontext.NewEvaluationContext(keyAlice),
				flagdef.Context{
					Service:        svc,
					Segments:       leavingProvider{leave: leave},
					RequestContext: reqCtx,
				},
			)

			assert.Equal(t, segment.StatusStoreError, details.SegmentStatus)
			assert.Empty(t, buf.String())
		})
	}
}

func (panicCapsProvider) Contains(context.Context, []segment.Lookup) error { return nil }

func (panicCapsProvider) Capabilities() segment.Capabilities { panic("capabilities crashed") }

// A store that fails, and a query that cannot be evaluated, are logged within the budget of failures of the Service:
// a caller or a down store cannot fill the log with one line for each evaluation. The clock is pinned, so no row
// depends on the time the loop takes; the rows share it and run one after the other.
func TestQueryContext_SegmentFailures_AreBoundedByTheBudget(t *testing.T) {
	t.Parallel()

	const evaluations = 100

	tests := []struct {
		provider segment.Provider
		makeCtx  func(context.Context) context.Context // nil: the evaluation has no request context
		attrs    map[string]any
		name     string
		query    string
		wantLog  string
	}{
		{
			name: "the store is down (rules)", query: nikunjyInclude, provider: failingProvider{},
			wantLog: logSegmentFailed,
		},
		{
			name: "the store is down (jsonlogic)", query: jsonInclude, provider: failingProvider{},
			wantLog: logSegmentFailed,
		},
		{
			name:     "rules: an invalid operation in another term",
			query:    `plan gt true and targetingKey in segment("beta")`,
			provider: segment.NewMemoryProvider(map[string][]string{segBeta: {keyAlice}}),
			attrs:    map[string]any{planAttr: planPro},
			wantLog:  logNikunjyError,
		},
		{
			name: "jsonlogic: a leaf that fails when it is applied",
			query: `{"and": [{"inSegment": [{"var": "targetingKey"}, "beta"]}, ` +
				`{"map": [{"var": "targetingKey"}, {"var": ""}]}]}`,
			provider: segment.NewMemoryProvider(map[string][]string{segBeta: {keyAlice}}),
			wantLog:  logJSONLogicError,
		},
		{
			name: "rules: a provider that panics outside its calls", query: nikunjyInclude,
			provider: panicCapsProvider{}, makeCtx: endedContext, wantLog: logSegmentFailed,
		},
		{
			name: "jsonlogic: a provider that panics outside its calls", query: jsonInclude,
			provider: panicCapsProvider{}, makeCtx: endedContext, wantLog: logSegmentFailed,
		},
	}

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		for _, tt := range tests {
			var buf syncBuffer

			svc := flagdef.NewService(flagdef.WithLogger(slog.New(slog.NewTextHandler(&buf, nil))))
			flag := onOffFlag(queryRule("r", tt.query))
			require.NoError(t, flag.IsValid(svc), tt.name)

			builder := ffcontext.NewEvaluationContextBuilder(keyAlice)
			for key, value := range tt.attrs {
				builder.AddCustom(key, value)
			}

			evaluate := func(count int) {
				for range count {
					_, _ = flag.Value(
						"f",
						builder.Build(),
						flagdef.Context{
							Service:        svc,
							Segments:       tt.provider,
							RequestContext: requestContextOf(t, tt.makeCtx),
						},
					)
				}
			}

			evaluate(evaluations)

			assert.Equal(t, 5, strings.Count(buf.String(), tt.wantLog), "%s: the budget of one second", tt.name)

			control.StepElapsed(time.Second)
			evaluate(1)

			assert.Equal(t, 6, strings.Count(buf.String(), tt.wantLog), "%s: the next second", tt.name)
			assert.Contains(t, buf.String(), "suppressed=95", tt.name)
		}
	})
}

// The window of the budget opens at the first failure it admits and lasts one second of elapsed time: 999 ms is the
// same window, 1000 ms a new one, and every failure is either logged or counted in the line that opens the next window.
func TestQueryContext_FailureBudget_Windows(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		first          int
		step           time.Duration
		second         int
		wantLines      int
		wantSuppressed int
	}{
		{name: "999 ms stays in the window", first: 8, step: 999 * time.Millisecond, second: 3, wantLines: 5},
		{name: "1000 ms opens a new window", first: 8, step: time.Second, second: 3, wantLines: 8, wantSuppressed: 3},
		{
			name: "a thousand in one window and one in the next", first: 1000, step: time.Second, second: 1,
			wantLines: 6, wantSuppressed: 995,
		},
	}

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		for _, tt := range tests {
			logs := &lockedLog{}
			svc := flagdef.NewService(flagdef.WithLogger(slog.New(slog.NewJSONHandler(logs, nil))))

			_ = failures(svc, logs, tt.first)

			control.StepElapsed(tt.step)

			lines := failures(svc, logs, tt.second)

			require.Len(t, lines, tt.wantLines, tt.name)

			if tt.wantSuppressed > 0 {
				assert.Contains(t, logs.String(), `"suppressed":`+strconv.Itoa(tt.wantSuppressed), tt.name)

				// nothing is lost: what was logged and what the lines say was left out make the failures
				assert.Equal(t, tt.first+tt.second, len(lines)+tt.wantSuppressed, tt.name)
			}
		}
	})
}

// The second of the budget is elapsed time: a system clock that is set back does not mute the log until the date
// catches up.
func TestRule_Evaluate_FailureBudgetSurvivesTheClockSetBack(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		logs := &lockedLog{}
		svc := flagdef.NewService(flagdef.WithLogger(slog.New(slog.NewJSONHandler(logs, nil))))

		require.Len(t, failures(svc, logs, 8), 5)

		control.StepWall(-time.Hour)
		control.StepElapsed(time.Second)

		lines := failures(svc, logs, 1)
		require.Len(t, lines, 6)
		assert.Contains(t, lines[5], `"suppressed":3`)
	})
}

// A system clock that is set forward does not open the next second of the budget: only elapsed time does.
func TestRule_Evaluate_FailureBudgetIgnoresTheClockSetForward(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		logs := &lockedLog{}
		svc := flagdef.NewService(flagdef.WithLogger(slog.New(slog.NewJSONHandler(logs, nil))))

		require.Len(t, failures(svc, logs, 8), 5)

		control.StepWall(time.Hour)

		assert.Len(t, failures(svc, logs, 3), 5)
	})
}

// Store failures log at warn level. A Service whose handler is enabled at error level only emits none of them, so
// they do not use the budget of the second: the evaluation error that follows is still logged.
func TestQueryContext_StoreFailures_DisabledWarningsDoNotUseTheBudget(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, _ *clocktest.Control) {
		t.Helper()

		var buf syncBuffer

		handler := slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelError})
		svc := flagdef.NewService(flagdef.WithLogger(slog.New(handler)))

		down := onOffFlag(queryRule("r", nikunjyInclude))
		require.NoError(t, down.IsValid(svc))

		broken := onOffFlag(queryRule("r", `plan gt true and targetingKey in segment("beta")`))
		require.NoError(t, broken.IsValid(svc))

		for range 5 {
			_, _ = down.Value("f", ffcontext.NewEvaluationContext(keyAlice),
				flagdef.Context{Service: svc, Segments: failingProvider{}})
		}

		assert.Empty(t, buf.String(), "the warnings are not enabled")

		member := segment.NewMemoryProvider(map[string][]string{segBeta: {keyAlice}})
		pro := ffcontext.NewEvaluationContextBuilder(keyAlice).AddCustom(planAttr, planPro).Build()

		_, _ = broken.Value("f", pro, flagdef.Context{Service: svc, Segments: member})

		assert.Equal(t, 1, strings.Count(buf.String(), logNikunjyError))
		assert.NotContains(t, buf.String(), "suppressed")
	})
}
