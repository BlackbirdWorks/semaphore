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
