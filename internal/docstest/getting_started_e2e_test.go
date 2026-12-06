//go:build docker

package docstest_test

import (
	"context"
	"os/exec"
	"testing"
)

// The getting-started pages are followed literally, with a gopherstack emulator that each page starts itself.
func TestGettingStartedRunsAsWritten(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		page     string
		port     string
		emulator string
	}{
		{name: "docs page", page: gettingPage, port: "1031", emulator: "semaphore-s3"},
		{name: "user guide", page: guideGettingPage, port: "1061", emulator: "semaphore-guide-s3"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runPage(t, tt.page, tt.port, func(ctx context.Context) {
				_ = exec.CommandContext(ctx, "docker", "rm", "-f", tt.emulator).Run()
			})
		})
	}
}
