package flagstate_test

import (
	"bytes"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

func TestAllFlags_MarshalDoesNotMutateMetadata(t *testing.T) {
	t.Parallel()

	const (
		metaOwner = "owner"
		metaTeam  = "team"
	)

	tests := []struct {
		name               string
		status             segment.Status
		streaming          bool
		wantContainsStatus bool
		wantMetadataLen    int
	}{
		{
			name: "stale status MarshalJSON", status: segment.StatusStale,
			wantContainsStatus: true, wantMetadataLen: 1,
		},
		{
			name: "store error status MarshalJSONTo", status: segment.StatusStoreError,
			streaming: true, wantContainsStatus: true, wantMetadataLen: 1,
		},
		{
			name: "none status MarshalJSON", status: segment.StatusNone,
			wantContainsStatus: false, wantMetadataLen: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flags := flagstate.NewAllFlags()
			state := &flagstate.FlagState{
				Value:         true,
				Timestamp:     0,
				VariationType: "",
				TrackEvents:   false,
				Failed:        false,
				ErrorCode:     "",
				ErrorDetails:  "",
				Reason:        "",
				SegmentStatus: tt.status,
				Metadata:      map[string]any{metaOwner: metaTeam},
			}
			flags.AddFlag("f", state)

			var wg sync.WaitGroup

			for range 8 {
				wg.Go(func() {
					var (
						data []byte
						err  error
					)

					if tt.streaming {
						var buf bytes.Buffer

						enc := jsontext.NewEncoder(&buf, jsonkit.Wire())
						err = flags.MarshalJSONTo(enc)
						data = buf.Bytes()
					} else {
						data, err = jsonv2.Marshal(flags, jsonkit.Wire())
					}

					assert.NoError(t, err) //nolint:testifylint // assert is required off the test goroutine
					assert.Equal(t, tt.wantContainsStatus, bytes.Contains(data, []byte("segmentStatus")))
				})
			}

			wg.Wait()

			got := flags.GetFlags()["f"].Metadata
			require.Len(t, got, tt.wantMetadataLen)
			assert.Equal(t, metaTeam, got[metaOwner])
		})
	}
}
