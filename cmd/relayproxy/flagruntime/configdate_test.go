package flagruntime_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
)

// A change notification carries the date of the flag set that changed: the newest modification time that the store
// reported among its objects.
func TestEngineChangeCarriesTheDateOfTheFlagSet(t *testing.T) {
	t.Parallel()

	r := newRig(t, flagruntime.Hooks{})
	r.start()

	stamped := func(valueA, hoursA int) objs {
		return objs{
			"fa": flagsAt(hoursA, valueA, "f"), "fb": flagsAt(3, 2, "g"),
			setsName: setsAt(t, 2, fset("a", src("fa"), keyA), fset("b", src("fb"), keyB)),
		}
	}

	r.feed(content(1, stamped(1, 5)))

	want := map[string]time.Time{"a": hoursAfter(5), "b": hoursAfter(3)}

	for _, change := range drain(t, r, 2) {
		require.NotNil(t, change.Config)
		assert.Equal(t, want[change.FlagSet], change.Config.ModifiedAt, change.FlagSet)
	}

	r.feed(content(2, stamped(10, 9)))

	changed := r.nextChange()

	assert.Equal(t, "a", changed.FlagSet, "only the flag set of the changed flags is rebuilt")
	require.NotNil(t, changed.Config)
	assert.Equal(t, hoursAfter(9), changed.Config.ModifiedAt)
}
