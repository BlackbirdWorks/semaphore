package segment_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

func TestRun_SyncValidatesOptionsAtStartup(t *testing.T) {
	t.Parallel()

	const flagColumn = "--column"

	tests := []struct {
		name         string
		extra        []string
		wantExitCode int
	}{
		{name: "negative batch size", extra: []string{"--batch-size=-1"}, wantExitCode: helper.ExitInvalid},
		{name: "negative column", extra: []string{flagColumn + "=-1"}, wantExitCode: helper.ExitInvalid},
		{name: "negative temp ttl", extra: []string{"--temp-ttl=-1s"}, wantExitCode: helper.ExitInvalid},
		{name: "too small max line bytes", extra: []string{"--max-line-bytes=1"}, wantExitCode: helper.ExitInvalid},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			admin, mem, client := admintest.New(), segmentstest.NewMemory(), newFakeS3()

			args := append([]string{cmdSync, flagOnce, flagFrom, urlIDs}, s3Common(fileS3)...)
			args = append(args, tt.extra...)

			got := runShared(t, admin, mem, client, args...)
			require.Error(t, got.err)
			assert.Equal(t, tt.wantExitCode, helper.ExitCodeOf(got.err))
		})
	}
}
