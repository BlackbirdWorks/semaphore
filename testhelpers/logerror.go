package testhelpers

import (
	"testing"
)

// LogError records an error that a test ignores on purpose: the call is expected to fail (a second close, the answer
// of a store that was cut off, a teardown after the failure the test injected) and the test asserts the effect
// elsewhere. The error is read and logged, so a reader of the output sees it.
func LogError(tb testing.TB, err error, _ ...any) {
	tb.Helper()

	if err != nil {
		tb.Logf("ignored on purpose: %v", err)
	}
}
