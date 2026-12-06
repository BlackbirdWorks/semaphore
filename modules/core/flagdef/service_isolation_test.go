package flagdef_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// Two services hold their own evaluator for the same query text: a query compiled on one is compiled again on the
// other, the counters of one do not move when the other works, and closing one leaves the other with what it holds.
func TestService_TwoServicesKeepTheirOwnEvaluator(t *testing.T) {
	t.Parallel()

	date := clocktest.Instant()
	compiledOnce := flagdef.Stats{QueriesCompiled: 1, CompiledQueries: 1, QueriesParsed: 1, ParsedQueries: 1}

	first, second := flagdef.NewService(), flagdef.NewService()
	flagOne := onOffFlag(queryRule("a", queryPlanPro))
	flagTwo := onOffFlag(queryRule("a", queryPlanPro))

	evaluate(first, flagOne, date)

	assert.Equal(t, compiledOnce, first.Stats())
	assert.Equal(t, flagdef.Stats{}, second.Stats(), "what the first service compiled is not known to the second")

	evaluate(second, flagTwo, date)

	assert.Equal(t, compiledOnce, first.Stats(), "the work of the second service does not count on the first")
	assert.Equal(t, compiledOnce, second.Stats(), "the same text is compiled again by the second service")

	first.Close()

	assert.Equal(t, flagdef.Stats{QueriesCompiled: 1, QueriesParsed: 1}, first.Stats(), "Close empties the first")
	assert.Equal(t, compiledOnce, second.Stats(), "Close of the first does not touch the second")

	evaluate(second, flagTwo, date)

	require.Equal(
		t,
		compiledOnce,
		second.Stats(),
		"the second still evaluates with its own evaluator, compiling nothing",
	)
}
