//go:build !linux

package childtest

import (
	"fmt"
	"os"
)

// selfPath is the path that starts this test binary: the system has no fixed name for it, so it asks for the path of
// the running executable.
func selfPath() (string, error) {
	exe, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("path of the test binary: %w", err)
	}

	return exe, nil
}
