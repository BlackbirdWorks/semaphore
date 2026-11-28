package flagruntime_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

func configDateObjs(t *testing.T, valueA int) objs {
	t.Helper()

	return objs{
		"fa":     flagsObj(valueA, "f"),
		"fb":     flagsObj(2, "g"),
		setsName: setsObj(t, fset("a", src("fa"), keyA), fset("b", src("fb"), keyB)),
	}
}

// The configuration date is the createdAt of the generation the runtime serves: two replicas on the same generation
// agree, whether one of them started on it and the other one reused a flag set from an earlier generation, and a
// replica on an older generation has the older date.
func TestRuntime_ConfigDateIsThatOfTheServedGeneration(t *testing.T) {
	t.Parallel()

	older := clocktest.Instant().Add(-2 * time.Hour)
	newer := clocktest.Instant().Add(-time.Hour)

	build := func(builder *flagruntime.Builder, gen uint64, created time.Time, valueA int) *flagruntime.Runtime {
		in := content(gen, configDateObjs(t, valueA))
		in.CreatedAt = created

		built, err := builder.Build(context.Background(), in)
		require.NoError(t, err)

		builder.Commit(built)

		return built.Runtime
	}

	reusing := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})
	fresh := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})

	behind := build(reusing, 1, older, 1)
	current := build(reusing, 2, newer, 10)
	started := build(fresh, 2, newer, 10)

	assert.Same(t, behind.FlagSets["b"], current.FlagSets["b"], "the flag set is reused by pointer")
	assert.Equal(t, older, behind.ConfigDate, "a replica on the older generation is behind")
	assert.Equal(t, newer, current.ConfigDate)
	assert.Equal(t, current.ConfigDate, started.ConfigDate, "the same generation, the same date, reused or not")
	assert.Equal(t, current.FlagSets["b"].ConfigETag(), started.FlagSets["b"].ConfigETag())
}

// A change notification carries the configuration date of the generation that produced it, for every flag set it
// names.
func TestEngineChangeCarriesTheConfigDateOfTheGeneration(t *testing.T) {
	t.Parallel()

	r := newRig(t, flagruntime.Hooks{})
	r.start()

	created := clocktest.Instant().Add(-time.Hour)

	first := content(1, configDateObjs(t, 1))
	first.CreatedAt = created.Add(-time.Hour)
	r.feed(first)

	for _, change := range drain(t, r, 2) {
		require.NotNil(t, change.Config)
		assert.Equal(t, first.CreatedAt, change.Config.ModifiedAt, change.FlagSet)
	}

	second := content(2, configDateObjs(t, 10))
	second.CreatedAt = created
	r.feed(second)

	changed := r.nextChange()

	assert.Equal(t, "a", changed.FlagSet, "only the flag set of the changed flags is rebuilt")
	require.NotNil(t, changed.Config)
	assert.Equal(t, created, changed.Config.ModifiedAt)
}
