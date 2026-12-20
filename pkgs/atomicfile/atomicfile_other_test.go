//go:build !unix

package atomicfile_test

import (
	"testing"
)

// fifoIsFed has nothing to test where the system has no named pipes in the file system.
func fifoIsFed(t *testing.T) {
	t.Helper()

	t.Skip("named pipes (mkfifo) exist on unix systems only")
}
