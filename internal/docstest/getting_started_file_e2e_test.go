package docstest_test

import (
	"context"
	"testing"
)

// The directory pages need no emulator: they run everywhere, in the normal test run.
func TestGettingStartedFileStoreRunsAsWritten(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		page string
		slot int
	}{
		{name: "docs page", page: gettingFilePage, slot: 2},
		{name: "user guide", page: guideGettingFilePage, slot: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runPage(t, tt.page, tt.slot, func(context.Context) {})
		})
	}
}
