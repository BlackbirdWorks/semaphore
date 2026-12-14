package flagdef_test

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// failures evaluates a rule whose query does not parse count times and returns the lines logged so far.
func failures(t *testing.T, svc *flagdef.Service, logs *lockedLog, count int) []string {
	t.Helper()

	rule := flagdef.Rule{Name: new("r"), Query: new("tier eq ("), VariationResult: new("on")}
	user := ffcontext.NewEvaluationContextBuilder("u").AddCustom("tier", "gold").Build()

	for range count {
		_, _ = rule.Evaluate(svc, "u", atFixedNow(user), "flag-under-test", false)
	}

	return strings.Split(strings.TrimSpace(logs.String()), "\n")
}

// A caller can make a rule fail with every request: the Service logs the first failures of each second, not all of them.
func TestRule_Evaluate_BoundsTheLogOfFailingQueries(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		failures int
		want     int
	}{
		{name: "one failure is logged", failures: 1, want: 1},
		{name: "a burst is cut to the budget of the second", failures: 1000, want: 5},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logs := &lockedLog{}
			svc := flagdef.NewService(flagdef.WithLogger(slog.New(slog.NewJSONHandler(logs, nil))))

			lines := failures(t, svc, logs, tt.failures)

			assert.Len(t, lines, tt.want)
			assert.NotContains(t, logs.String(), "gold", "the value of an attribute is not logged")
		})
	}
}

// The line after a quiet second says how many failures the second before left out.
func TestRule_Evaluate_SaysHowManyFailuresWereLeftOut(t *testing.T) {
	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		logs := &lockedLog{}
		svc := flagdef.NewService(flagdef.WithLogger(slog.New(slog.NewJSONHandler(logs, nil))))

		require.Len(t, failures(t, svc, logs, 8), 5)

		control.StepWall(time.Second)

		lines := failures(t, svc, logs, 1)
		require.Len(t, lines, 6)
		assert.Contains(t, lines[5], `"suppressed":3`)
	})
}
