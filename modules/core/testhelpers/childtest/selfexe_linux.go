package childtest

import (
	"context"
	"os/exec"
)

// selfCommand is a command that starts this test binary, as Linux names it.
func selfCommand(ctx context.Context) (*exec.Cmd, error) {
	return exec.CommandContext(ctx, "/proc/self/exe"), nil
}
