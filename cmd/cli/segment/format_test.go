package segment_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

func TestStat_MetadataFormatOutput(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		setup     func(mem *segmentstest.Memory)
		wantLines []string
	}{
		{
			name: "prints format 1 and writer hints",
			setup: func(mem *segmentstest.Memory) {
				mem.PlantRawMeta(snapMeta, &store.Meta{
					Version: 3, Layout: store.LayoutSet, Mode: store.ModeSnapshot,
					Format: 1, Normalize: normalizeTrimLower, MaxIDBytes: 512, HasMaxIDBytes: true, Writer: "v1.2.3",
				})
			},
			wantLines: []string{
				"meta format: 1",
				"meta normalize: trimLower",
				"meta maxIdBytes: 512",
				"meta writer: v1.2.3",
			},
		},
		{
			name: "prints unsupported format 2",
			setup: func(mem *segmentstest.Memory) {
				mem.PlantRawMeta(snapMeta, &store.Meta{
					Format: 2, FormatUnsupported: true,
				})
			},
			wantLines: []string{"meta format: 2 (unsupported)"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem, fake := segmentstest.NewMemory(), admintest.New()
			tt.setup(mem)

			got := runOn(t, func() *segment.Backend { return backendOf(fake, mem) }, "", cmdArgs(cmdStat, segSnap)...)
			require.NoError(t, got.err)

			for _, line := range tt.wantLines {
				assert.Contains(t, got.stdout, line)
			}
		})
	}
}
