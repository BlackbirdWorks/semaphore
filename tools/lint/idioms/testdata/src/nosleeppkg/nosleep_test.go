package nosleeppkg

import (
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func helperOnlyInBubble() {
	time.Sleep(time.Second)
}

func sharedHelper() {
	time.Sleep(time.Second) // want "time.Sleep outside a testing/synctest bubble"
}

func sharedSubHelper() {
	time.Sleep(time.Second) // want "time.Sleep outside a testing/synctest bubble"
}

func TestBubble(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(time.Second)
		helperOnlyInBubble()
		sharedHelper()
		sharedSubHelper()
		t.Cleanup(func() { time.Sleep(time.Second) })
		t.Run("sub", func(t *testing.T) { time.Sleep(time.Second) })
		var wg sync.WaitGroup
		wg.Go(func() { time.Sleep(time.Second) })
		step := func() {
			time.Sleep(time.Millisecond)
			synctest.Wait()
		}
		step()
	})
}

func TestReal(t *testing.T) {
	time.Sleep(time.Millisecond) // want "time.Sleep outside a testing/synctest bubble"
	t.Cleanup(func() {
		time.Sleep(time.Millisecond) // want "time.Sleep outside a testing/synctest bubble"
	})
	t.Run("sub", func(t *testing.T) {
		sharedSubHelper()
	})
	sharedHelper()
	//idioms:allow nosleep: deliberate simulated delay
	time.Sleep(time.Millisecond)
}

func bubbleCleanupHelper(tb testing.TB) {
	tb.Cleanup(func() { time.Sleep(time.Second) })
}

func outerCleanupHelper(tb testing.TB) {
	tb.Cleanup(func() {
		time.Sleep(time.Second) // want "time.Sleep outside a testing/synctest bubble"
	})
}

func sharedCleanupHelper() {
	time.Sleep(time.Second) // want "time.Sleep outside a testing/synctest bubble"
}

func TestOuterCleanup(outer *testing.T) {
	synctest.Test(outer, func(inner *testing.T) {
		inner.Cleanup(func() { time.Sleep(time.Second) })
		outer.Cleanup(func() {
			time.Sleep(time.Second) // want "time.Sleep outside a testing/synctest bubble"
		})
		bubbleCleanupHelper(inner)
		outerCleanupHelper(outer)
		outer.Cleanup(sharedCleanupHelper)
		sharedCleanupHelper()
		registerBubble := func(tb testing.TB) {
			tb.Cleanup(func() { time.Sleep(time.Second) })
		}
		registerBubble(inner)
		registerOuter := func(tb testing.TB) {
			tb.Cleanup(func() {
				time.Sleep(time.Second) // want "time.Sleep outside a testing/synctest bubble"
			})
		}
		registerOuter(outer)
		registerMixed := func(tb testing.TB) {
			tb.Cleanup(func() {
				time.Sleep(time.Second) // want "time.Sleep outside a testing/synctest bubble"
			})
		}
		registerMixed(inner)
		registerMixed(outer)
		func(tb testing.TB) {
			tb.Cleanup(func() { time.Sleep(time.Second) })
		}(inner)
	})
}
