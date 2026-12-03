package polling_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
)

// nextPass reads events until the end of a pass that names the scope as waiting or as incomplete (or, for a want of
// none, the first end of a pass that has no waiting place), and returns it.
func (r *laneRig) nextPass(t *testing.T, match func(*flagsource.Event) bool) flagsource.Event {
	t.Helper()

	timeout := time.After(lanesBound)

	for {
		select {
		case event := <-r.out:
			if event.Kind == flagsource.KindPass && match(&event) {
				return event
			}
		case <-timeout:
			require.FailNow(t, "the expected end of a pass did not come", "stats %+v", r.src.Stats())
		}
	}
}

// The first look of every place is reported once: a place that has not ended it is waiting, a place whose first look
// failed has reported (it is incomplete, not waiting), and a place that answers leaves the waiting list.
func TestSource_Run_FirstReport(t *testing.T) {
	t.Parallel()

	t.Run("a place that hangs is waiting until it answers", func(t *testing.T) {
		t.Parallel()

		storeA := newGatedStore(map[string]string{setsPrefix + "a.yaml": setA, fileA: flagFile(1)})
		storeB := newGatedStore(map[string]string{setsPrefix + "b.yaml": setB, fileB: flagFile(2)})
		storeB.hangOn("list")

		rig := startLanes(t, map[string]*gatedStore{"a": storeA, "b": storeB}, []polling.SourceSpec{
			{Connection: "a", Prefix: setsPrefix}, {Connection: "b", Prefix: setsPrefix},
		})

		awaitEntered(t, storeB)

		end := rig.nextPass(t, func(ev *flagsource.Event) bool { return len(ev.Present) == 1 })
		assert.Equal(t, []flagsource.Scope{scopeB()}, end.Waiting)
		require.Len(t, end.Incomplete, 1)
		assert.Equal(t, scopeB(), end.Incomplete[0].Scope)

		storeB.open()

		end = rig.nextPass(t, func(ev *flagsource.Event) bool { return len(ev.Present) == 2 })
		assert.Empty(t, end.Waiting)
		assert.Empty(t, end.Incomplete)

		rig.stop(t)
	})

	t.Run("a place whose first look failed has reported", func(t *testing.T) {
		t.Parallel()

		storeA := newGatedStore(map[string]string{setsPrefix + "a.yaml": setA, fileA: flagFile(1)})
		storeB := newGatedStore(nil)
		storeB.failList, storeB.failErr = true, errDown

		rig := startLanes(t, map[string]*gatedStore{"a": storeA, "b": storeB}, []polling.SourceSpec{
			{Connection: "a", Prefix: setsPrefix}, {Connection: "b", Prefix: setsPrefix},
		})

		end := rig.nextPass(t, func(ev *flagsource.Event) bool { return len(ev.Waiting) == 0 && len(ev.Present) == 1 })
		assert.Empty(t, end.Waiting, "a failure is a report: nothing waits for the place any more")
		require.Len(t, end.Incomplete, 1)
		assert.Equal(t, scopeB(), end.Incomplete[0].Scope)

		rig.stop(t)
	})
}
