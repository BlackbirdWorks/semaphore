package polling_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

// A file of a flag set that is served, and whose new version hangs (the store ignores its context), costs the pass one
// read bound and not two: the set is sent at the read bound after the pass began, one nanosecond earlier nothing is
// sent, and the event keeps the healthy file and names the hung one as a failed file with the reason timeout. (The
// other bound, the pass bound, is the interval: the next pass begins at its time, it does not wait for the hung read.)
func TestSource_Run_AHungFileOfAServedSetCostsOneReadBound(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store := newHangStore(hangFiles())
		run := runHangWith(t, store, time.Now().Add(-time.Second), fastPoll, 4)

		synctest.Wait()

		before := setOf(run.drain(), "ab.yaml")
		require.NotNil(t, before)
		assert.Equal(t, map[string]string{fileA: flagFile(1), fileB: flagFile(2)}, filesOf(before))

		// the second pass begins one interval after the first
		passTwo := time.Now().Add(fastPoll)

		store.put(fileB, flagFile(7))
		store.hang(fileB, hangIgnore, flagFile(2))

		time.Sleep(time.Until(passTwo.Add(fastBound - time.Nanosecond)))
		synctest.Wait()

		assert.Empty(t, run.drain(), "the pass waits for the hung read for the whole bound")

		time.Sleep(time.Nanosecond)
		synctest.Wait()

		assert.Equal(t, passTwo.Add(fastBound), time.Now())

		after := setOf(run.drain(), "ab.yaml")
		require.NotNil(t, after)
		assert.Equal(t, map[string]string{fileA: flagFile(1)}, filesOf(after), "the healthy file is served")
		require.Len(t, after.Failed, 1)
		assert.Equal(t, fileB, after.Failed[0].Ref.Key)
		assert.Equal(t, flagsource.ReasonTimeout, after.Failed[0].Reason)

		close(store.release)
		run.stop(t)
	})
}

// A flag set file that was never served and whose read hangs is told once with the reason timeout and no bytes: a new
// listing marker of the object while the read still runs is not a new state, so the next passes send nothing for it.
// (Any other reason with no bytes would be told again for each marker, as a problem with a new text.)
func TestSource_Run_AHungFlagSetFileWithANewMarkerIsNotToldAgain(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		store := newHangStore(map[string]string{
			setsPrefix + "ok.yaml":  setOK,
			fileOK:                  flagFile(1),
			setsPrefix + "bad.yaml": setOnlyC,
			fileC:                   flagFile(1),
		})
		store.hang(setsPrefix+"bad.yaml", hangIgnore, setOnlyC)

		run := runHangWith(t, store, time.Now().Add(-time.Second), fastPoll, 4)

		time.Sleep(fastBound)
		synctest.Wait()

		told := setOf(run.drain(), "bad.yaml")
		require.NotNil(t, told, "the hung flag set file is told at the read bound")
		assert.Equal(t, flagsource.KindUnreadable, told.Kind)
		assert.Equal(t, flagsource.ReasonTimeout, told.Reason)
		assert.Empty(t, told.Bytes)

		for version := range 5 {
			store.put(setsPrefix+"bad.yaml", setOnlyC+"# "+string(rune('a'+version))+"\n")

			time.Sleep(fastPoll)
			synctest.Wait()

			assert.Nil(t, setOf(run.drain(), "bad.yaml"), "pass %d: a new marker of a hung object is no news", version)
		}

		close(store.release)
		run.stop(t)
	})
}
