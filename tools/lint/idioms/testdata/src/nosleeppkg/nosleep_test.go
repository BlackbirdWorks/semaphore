package nosleeppkg

import (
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

func TestBubble(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(time.Second)
		helperOnlyInBubble()
		sharedHelper()
		step := func() {
			time.Sleep(time.Millisecond)
			synctest.Wait()
		}
		step()
	})
}

func TestReal(t *testing.T) {
	time.Sleep(time.Millisecond) // want "time.Sleep outside a testing/synctest bubble"
	sharedHelper()
	//idioms:allow nosleep: deliberate simulated delay
	time.Sleep(time.Millisecond)
}
