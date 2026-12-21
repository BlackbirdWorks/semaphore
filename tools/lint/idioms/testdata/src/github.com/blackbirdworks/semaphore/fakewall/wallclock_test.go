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
	t.Cleanup(func() {
		_ = time.Now() // want "time.Now in non-synctest test"
	})
	synctest.Test(t, func(t *testing.T) {
		_ = time.Now()
		t.Cleanup(func() {
			_ = time.Now()
		})
	})
}

func TestOuterCleanupWallClock(outer *testing.T) {
	synctest.Test(outer, func(inner *testing.T) {
		inner.Cleanup(func() {
			_ = time.Now()
		})
		outer.Cleanup(func() {
			_ = time.Now() // want "time.Now in non-synctest test"
		})
	})
}
