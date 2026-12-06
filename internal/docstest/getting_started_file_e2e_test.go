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
		port string
	}{
		{name: "docs page", page: gettingFilePage, port: "1041"},
		{name: "user guide", page: guideGettingFilePage, port: "1051"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runPage(t, tt.page, tt.port, func(context.Context) {})
		})
	}
}
