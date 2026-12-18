//go:build !linux

package childtest

import "os"

// selfExe is this test binary: the system has no name for it that is always right, and go test starts it by its full path.
var selfExe = os.Args[0]
