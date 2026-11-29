// Package leakwait is the goroutine leak check that the TestMain of a package runs once its tests ended.
//
// A goroutine that a Close started is not always gone when Close returns (a client of a database ends its reader and
// writer goroutines in the background), so a single look at the goroutine dump right after the tests is a race. Wait
// looks again until nothing that matches is left, and fails only when the bound ends first.
package leakwait

import (
	"bytes"
	"runtime/pprof"
	"strings"
	"time"
)

// Bound is how long a goroutine that is winding down is given to end. It only matters when there is a leak.
const Bound = 30 * time.Second

const (
	pollEvery = 5 * time.Millisecond
	// fullStacks is the debug level of the goroutine profile that prints the full stack of every goroutine.
	fullStacks = 2
)

// Wait polls the goroutine dump until no goroutine matches, or until bound ends. It returns the stacks of the
// goroutines that still match (nil when none do). match gets the full stack of one goroutine.
func Wait(bound time.Duration, match func(stack string) bool) []string {
	deadline := time.NewTimer(bound)
	defer deadline.Stop()

	tick := time.NewTicker(pollEvery)
	defer tick.Stop()

	for {
		left := Matching(match)
		if len(left) == 0 {
			return nil
		}

		select {
		case <-deadline.C:
			return Matching(match)
		case <-tick.C:
		}
	}
}

// Matching returns the stacks of the goroutines that match now.
func Matching(match func(stack string) bool) []string {
	var dump bytes.Buffer

	_ = pprof.Lookup("goroutine").WriteTo(&dump, fullStacks)

	var left []string

	for stack := range strings.SplitSeq(dump.String(), "\n\n") {
		if strings.TrimSpace(stack) != "" && match(stack) {
			left = append(left, stack)
		}
	}

	return left
}

// Contains returns a matcher for the stacks that hold any of the strings.
func Contains(parts ...string) func(string) bool {
	return func(stack string) bool {
		for _, part := range parts {
			if strings.Contains(stack, part) {
				return true
			}
		}

		return false
	}
}
