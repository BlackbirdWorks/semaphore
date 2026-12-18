package flagdef_test

import (
	"context"
	"fmt"
	"log/slog"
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
)

// leavingProvider is a store that the client leaves during the call: the request ends while the call runs, and the call
// fails with the end of the request.
type leavingProvider struct {
	segment.NoCapabilities

	leave context.CancelFunc
}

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

			_, details := flag.Value("f", ffcontext.NewEvaluationContext(keyAlice),
				flagdef.Context{Service: svc, Segments: leavingProvider{leave: leave}, RequestContext: reqCtx})

			assert.Equal(t, segment.StatusStoreError, details.SegmentStatus)
			assert.Empty(t, buf.String())
		})
	}
}

// A store that fails, and a query that cannot be evaluated, are logged within the budget of failures of the Service:
// a caller or a down store cannot fill the log with one line for each evaluation.
func TestQueryContext_SegmentFailures_AreBoundedByTheBudget(t *testing.T) {
	t.Parallel()

	const evaluations = 100

	tests := []struct {
		provider segment.Provider
		attrs    map[string]any
		name     string
		query    string
		wantLog  string
	}{
		{
			name: "the store is down (rules)", query: nikunjyInclude, provider: failingProvider{},
			wantLog: "segment lookup failed",
		},
		{
			name: "the store is down (jsonlogic)", query: jsonInclude, provider: failingProvider{},
			wantLog: "segment lookup failed",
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
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var buf syncBuffer

			svc := flagdef.NewService(flagdef.WithLogger(slog.New(slog.NewTextHandler(&buf, nil))))
			flag := onOffFlag(queryRule("r", tt.query))
			require.NoError(t, flag.IsValid(svc))

			builder := ffcontext.NewEvaluationContextBuilder(keyAlice)
			for key, value := range tt.attrs {
				builder.AddCustom(key, value)
			}

			for range evaluations {
				_, _ = flag.Value("f", builder.Build(), flagdef.Context{Service: svc, Segments: tt.provider})
			}

			assert.Equal(t, 5, strings.Count(buf.String(), tt.wantLog), "the budget of one second")
		})
	}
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
