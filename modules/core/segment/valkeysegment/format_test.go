package valkeysegment_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

func TestProvider_MetadataFormat(t *testing.T) {
	t.Parallel()

	const memberAda = "ada"

	tests := []struct {
		name            string
		rawFormat       string
		wantLabel       string
		wantLookups     int
		wantState       segment.State
		omitFormat      bool
		wantUnsupported bool
	}{
		{
			name: "missing format is treated as 1", omitFormat: true,
			wantLabel: "1", wantState: segment.Member, wantLookups: 1,
		},
		{
			name: "format 1 works normally", rawFormat: "1",
			wantLabel: "1", wantState: segment.Member, wantLookups: 1,
		},
		{
			name: "format 2 refuses lookup and snapshot reads", rawFormat: "2",
			wantUnsupported: true, wantLabel: "2", wantState: segment.Unknown,
		},
		{
			name: "non-numeric format does not echo raw text", rawFormat: "secret-fmt-value",
			wantUnsupported: true, wantLabel: "invalid", wantState: segment.Unknown,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newStubServer(t)
			srv.sets[snapSetKey] = map[string]bool{memberAda: true}

			if tt.omitFormat {
				writeMeta(srv, snapAlpha, 3)
			} else {
				writeMeta(srv, snapAlpha, 3, "format", tt.rawFormat)
			}

			prov := metaProvider(t, srv, snapAlpha)
			require.NoError(t, prov.RefreshMeta(t.Context()))

			meta, found := prov.MetaOf(snapAlpha)
			require.True(t, found)
			assert.Equal(t, tt.wantUnsupported, meta.FormatUnsupported)
			assert.Equal(t, tt.wantLabel, meta.FormatLabel())

			before := srv.count("smismember")
			lookups := []segment.Lookup{{Segment: snapAlpha, ID: memberAda}}
			err := prov.Contains(t.Context(), lookups)
			require.NoError(t, err)
			assert.Equal(t, tt.wantState, lookups[0].State)
			assert.Equal(t, tt.wantLookups, srv.count("smismember")-before)

			if tt.wantUnsupported {
				_, err = prov.Version(t.Context(), snapAlpha)
				require.ErrorIs(t, err, valkeysegment.ErrUnsupportedFormat)
				assert.NotContains(t, err.Error(), "secret")

				_, err = prov.Size(t.Context(), snapAlpha)
				require.ErrorIs(t, err, valkeysegment.ErrUnsupportedFormat)

				var memErr error
				for _, err = range prov.Members(t.Context(), snapAlpha) {
					memErr = err
				}

				require.ErrorIs(t, memErr, valkeysegment.ErrUnsupportedFormat)

				// Recovering back to format 1 restores normal operation.
				writeMeta(srv, snapAlpha, 4, "format", "1")
				require.NoError(t, prov.RefreshMeta(t.Context()))

				recovered := []segment.Lookup{{Segment: snapAlpha, ID: "ada"}}
				require.NoError(t, prov.Contains(t.Context(), recovered))
				assert.Equal(t, segment.Member, recovered[0].State)

				// Deleting metadata also clears unsupported state.
				writeMeta(srv, snapAlpha, 5, "format", "2")
				require.NoError(t, prov.RefreshMeta(t.Context()))
				srv.removeHash(metaKeyOf(snapAlpha))
				require.NoError(t, prov.RefreshMeta(t.Context()))

				cleared := []segment.Lookup{{Segment: snapAlpha, ID: "ada"}}
				require.NoError(t, prov.Contains(t.Context(), cleared))
				assert.Equal(t, segment.Member, cleared[0].State)

				return
			}

			ver, err := prov.Version(t.Context(), snapAlpha)
			require.NoError(t, err)
			assert.NotEmpty(t, ver)
		})
	}
}
