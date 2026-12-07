package flagdef_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// Two services hold their own evaluator for the same query text (for both Nikunjy and JsonLogic queries): a query
// compiled on one is compiled again on the other, the counters of one do not move when the other works, and closing
// one leaves the other with what it holds.
func TestService_TwoServicesKeepTheirOwnEvaluator(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		query        string
		wantCompiled flagdef.Stats
		wantClosed   flagdef.Stats
	}{
		{
			name:         "nikunjy",
			query:        queryPlanPro,
			wantCompiled: flagdef.Stats{QueriesCompiled: 1, CompiledQueries: 1, QueriesParsed: 1, ParsedQueries: 1},
			wantClosed:   flagdef.Stats{QueriesCompiled: 1, QueriesParsed: 1},
		},
		{
			name:         "jsonlogic",
			query:        queryAgeAdult,
			wantCompiled: flagdef.Stats{QueriesCompiled: 1, CompiledQueries: 1},
			wantClosed:   flagdef.Stats{QueriesCompiled: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			date := clocktest.Instant()

			first, second := flagdef.NewService(), flagdef.NewService()
			flagOne := onOffFlag(queryRule("a", tt.query))
			flagTwo := onOffFlag(queryRule("a", tt.query))

			evaluate(first, flagOne, date)

			assert.Equal(t, tt.wantCompiled, first.Stats())
			assert.Equal(
				t,
				flagdef.Stats{},
				second.Stats(),
				"what the first service compiled is not known to the second",
			)

			evaluate(second, flagTwo, date)

			assert.Equal(
				t,
				tt.wantCompiled,
				first.Stats(),
				"the work of the second service does not count on the first",
			)
			assert.Equal(
				t,
				tt.wantCompiled,
				second.Stats(),
				"the same text is compiled again by the second service",
			)

			first.Close()

			assert.Equal(t, tt.wantClosed, first.Stats(), "Close empties the first")
			assert.Equal(t, tt.wantCompiled, second.Stats(), "Close of the first does not touch the second")

			evaluate(second, flagTwo, date)

			require.Equal(
				t,
				tt.wantCompiled,
				second.Stats(),
				"the second still evaluates with its own evaluator, compiling nothing",
			)
		})
	}
}
