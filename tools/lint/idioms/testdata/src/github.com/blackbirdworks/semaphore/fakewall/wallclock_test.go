package fakewall

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestWallClock(t *testing.T) {
	_ = time.Now() // want "time.Now in non-synctest test"
	//idioms:allow wallclock: socket deadline uses runtime clock
	_ = time.Now()
	synctest.Test(t, func(t *testing.T) {
		_ = time.Now()
	})
}
