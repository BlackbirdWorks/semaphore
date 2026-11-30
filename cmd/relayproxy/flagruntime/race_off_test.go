//go:build !race

package flagruntime_test

// raceBuild tells that the test binary is built with the race detector, which adds allocations of its own.
const raceBuild = false
