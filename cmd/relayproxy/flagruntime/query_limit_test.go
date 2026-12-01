package flagruntime_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
)

// TestBuilder_QueryOverALimit checks what a query over a limit does to a flags object: the flag is rejected like
// any flag that fails validation, it keeps its last good definition, the other flags of the object are served, and the
// reason that /info shows names the limit and does not quote the query.
func TestBuilder_QueryOverALimit(t *testing.T) {
	t.Parallel()

	const secret = "Qy7WvMk3"

	good := "good:\n  variations: {on: true, off: false}\n  defaultRule: {variation: off}\n" +
		"bad:\n  variations: {on: true, off: false}\n  defaultRule: {variation: off}\n" +
		"  targeting:\n    - query: 'a eq 1'\n      variation: on\n"
	over := "good:\n  variations: {on: true, off: false}\n  defaultRule: {variation: on}\n" +
		"bad:\n  variations: {on: true, off: false}\n  defaultRule: {variation: off}\n" +
		"  targeting:\n    - query: '" + strings.Repeat("(", 201) + secret + " eq 1" + strings.Repeat(")", 201) +
		"'\n      variation: on\n"

	builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	first := objs{"f1": obj(flagruntime.KindFlags, []byte(good)), setsName: setsObj(t, fset("a", src("f1"), keyA))}

	buildAndCommit(t, builder, content(1, first))

	built := buildAndCommit(t, builder, content(2, first.with(objs{"f1": obj(flagruntime.KindFlags, []byte(over))})))
	status := built.Runtime.Status.Objects["f1"]

	require.Len(t, status.Rejected, 1)
	assert.Equal(t, "bad", status.Rejected[0].Flag)
	assert.True(t, status.Rejected[0].Kept, "the flag keeps its last good definition")
	assert.Contains(t, status.Rejected[0].Reason, "the nesting depth is 201, the limit is 200")
	assert.NotContains(t, status.Rejected[0].Reason, secret)
	assert.Equal(t, flagruntime.ObjectOK, status.State)

	served := built.Runtime.FlagSets["a"]
	_, ok := served.Flag("good")
	assert.True(t, ok, "the other flags of the object are served")
}
