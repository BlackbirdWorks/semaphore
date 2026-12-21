package loopwaitpkg

import (
	"bytes"
	"time"
)

func badLoops() {
	timer := time.NewTimer(time.Second)
	for range 2 {
		<-time.After(time.Millisecond)       // want "time.After inside a loop"
		t := time.NewTimer(time.Millisecond) // want "time.NewTimer inside a loop"
		t.Stop()
		timer.Reset(time.Millisecond) // want `\(\*time\.Timer\)\.Reset inside a loop`
		time.Sleep(time.Millisecond)  // want "time.Sleep inside a loop"
	}
	timer.Stop()
}

func okResetAndAllow() {
	var buf bytes.Buffer
	for range 2 {
		buf.Reset()
		//idioms:allow loopwait: intentional probe delay
		time.Sleep(time.Millisecond)
	}
	//idioms:allow loopwait: reason for nothing // want "unused idioms:allow loopwait directive"
	_ = buf
}

func badNoReason() {
	for range 1 {
		//idioms:allow loopwait // want "idioms:allow loopwait requires ': <reason>'"
		time.Sleep(time.Millisecond) // want "time.Sleep inside a loop"
	}
}
