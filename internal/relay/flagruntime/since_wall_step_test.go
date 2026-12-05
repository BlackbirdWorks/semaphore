package flagruntime_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// An object that stays not ok across builds keeps the elapsed-time mark of the build that first saw it so: the second
// build, after the system clock was set back an hour and 90 seconds passed, reports an age of 90 seconds.
func TestBuilder_ObjectSinceMarkIsCarriedOverAWallStep(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		builder := flagruntime.NewBuilder(newService(t), flagruntime.BuilderOptions{})

		var built *flagruntime.Built

		for generation := uint64(1); generation <= 2; generation++ {
			var err error

			// the reason changes, so the object is stamped again at the second build
			missing := flagruntime.Object{
				Kind:   flagruntime.KindFlags,
				State:  flagruntime.ObjectMissing,
				Reason: fmt.Sprintf("gone %d", generation),
			}

			built, err = builder.Build(context.Background(), content(generation, objs{
				"f1":     missing,
				setsName: setsObj(t, flagspec.FlagSet{Name: "a", Sources: src("f1"), APIKeys: []string{keyA}}),
			}))
			require.NoError(t, err)

			builder.Commit(built)

			if generation == 1 {
				control.StepWall(-time.Hour)
				control.StepElapsed(90 * time.Second)
			}
		}

		got := built.Runtime.Status.Objects["f1"]
		require.NotNil(t, got)
		assert.InDelta(t, 90, clock.Since(got.SinceAt).Seconds(), 0.001)
	})
}
