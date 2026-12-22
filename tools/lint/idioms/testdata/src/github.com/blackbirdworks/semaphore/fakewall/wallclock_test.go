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
		registerBubble := func(tb testing.TB) {
			tb.Cleanup(func() {
				_ = time.Now()
			})
		}
		registerBubble(inner)
		registerOuter := func(tb testing.TB) {
			tb.Cleanup(func() {
				_ = time.Now() // want "time.Now in non-synctest test"
			})
		}
		registerOuter(outer)
	})
}
