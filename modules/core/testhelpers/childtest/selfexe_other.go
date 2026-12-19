//go:build !linux

package childtest

import (
	"context"
	"fmt"
	"os"
	"os/exec"
)

// selfCommand is a command that starts this test binary: the system has no fixed name for it, so it asks for the path
// of the running executable.
func selfCommand(ctx context.Context) (*exec.Cmd, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("path of the test binary: %w", err)
	}

	return exec.CommandContext(ctx, exe), nil
}
