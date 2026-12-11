package dynamosegment_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
)

// Two chunks of one call that fail with different classes end as the more severe class by the ranking of the repo (the
// caller that left before the store that failed), whichever chunk finishes first: the chunk is chosen by the keys it
// holds, so the test orders nothing.
func TestProvider_Contains_ChunkClassesMergeBySeverity(t *testing.T) {
	t.Parallel()

	first := dynamoproto.MetaPK(segBeta) + "#u000" // in the first chunk of 100 keys (the keys are sorted)
	last := dynamoproto.MetaPK(segBeta) + "#u149"  // in the second chunk, of 50

	tests := []struct {
		failKeys map[string]error
		name     string
	}{
		{
			name:     "the caller leaves in the first chunk",
			failKeys: map[string]error{first: context.Canceled, last: errBoom},
		},
		{
			name:     "the caller leaves in the second chunk",
			failKeys: map[string]error{first: errBoom, last: context.Canceled},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			fake.failKeys = tt.failKeys

			lookups := make([]segment.Lookup, 150)
			for i := range lookups {
				lookups[i] = segment.Lookup{Segment: segBeta, ID: "u" + fmt.Sprintf("%03d", i)}
			}

			prov, _ := newProvider(t, fake, &dynamosegment.Options{Segments: keysOnly(segBeta)})

			err := prov.Contains(t.Context(), lookups)

			var lerr *dynamosegment.LookupError

			require.ErrorAs(t, err, &lerr)
			assert.Equal(t, dynamosegment.ClassCanceled, lerr.Class)
			assert.Equal(t, 150, lerr.Failed)
			require.ErrorIs(t, err, dynamosegment.ErrCanceled)
		})
	}
}
