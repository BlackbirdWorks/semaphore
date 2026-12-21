//go:build docker

package docstest_test

import (
	"context"
	"os/exec"
	"testing"

	"github.com/stretchr/testify/assert"
)

// The getting-started pages are followed literally, with a gopherstack emulator that each page starts itself.
func TestGettingStartedRunsAsWritten(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		page     string
		emulator string
		slot     int
	}{
		{name: "user guide", page: guideGettingPage, slot: 1, emulator: "semaphore-guide-s3"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runPage(t, tt.page, tt.slot, func(ctx context.Context) {
				assert.NoError(t, exec.CommandContext(ctx, "docker", "rm", "-f", tt.emulator).Run())
			})
		})
	}
}
