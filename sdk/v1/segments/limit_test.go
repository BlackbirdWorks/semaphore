package segments_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
)

// TestWriter_Set_LimitCountsTheNormalisedID: the writer counts the normalised id against WithMaxIDBytes, as the relay
// does when it reads (one function, resolver.KeyWithin): an id padded with blanks that normalises to the limit is
// stored under trimLower and refused as too long under none.
func TestWriter_Set_LimitCountsTheNormalisedID(t *testing.T) {
	t.Parallel()

	const limit = 8

	pad := strings.Repeat(" ", 5*limit)

	tests := []struct {
		name        string
		normalize   segments.Normalization
		id          string
		wantMembers []string
		want        segments.Rejections
	}{
		{
			name: "trimLower, padded id at the limit", normalize: segments.NormalizeTrimLower,
			id: pad + "AbcdefgH" + pad, wantMembers: []string{"abcdefgh"},
		},
		{
			name: "trimLower, multi-byte id at the limit", normalize: segments.NormalizeTrimLower,
			id: pad + "ÉÉÉÉ" + pad, wantMembers: []string{"éééé"},
		},
		{
			name: "trimLower, one byte over", normalize: segments.NormalizeTrimLower,
			id: pad + "abcdefghi" + pad, want: segments.Rejections{TooLong: 1},
		},
		{
			name: "none, the raw length counts", normalize: segments.NormalizeNone,
			id: pad + "abcdefgh" + pad, want: segments.Rejections{TooLong: 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()

			opts := append(inPlace(), segments.WithNormalize(tt.normalize), segments.WithMaxIDBytes(limit))

			rep, err := newWriter(t, mem, opts...).Set(instantCtx(t), segVIP, []string{tt.id, "ok"})
			require.NoError(t, err)
			require.NotNil(t, rep)

			assert.Equal(t, tt.want, rep.Rejected)
			assert.ElementsMatch(t, append(tt.wantMembers, "ok"), mem.Members(refOf(segVIP)))
		})
	}
}
