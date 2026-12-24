package valkeysegment_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

const memberAda = "ada"

func TestProvider_MetadataFormat(t *testing.T) {
	t.Parallel()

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

				recovered := []segment.Lookup{{Segment: snapAlpha, ID: memberAda}}
				require.NoError(t, prov.Contains(t.Context(), recovered))
				assert.Equal(t, segment.Member, recovered[0].State)

				// Deleting metadata also clears unsupported state.
				writeMeta(srv, snapAlpha, 5, "format", "2")
				require.NoError(t, prov.RefreshMeta(t.Context()))
				srv.removeHash(metaKeyOf(snapAlpha))
				require.NoError(t, prov.RefreshMeta(t.Context()))

				cleared := []segment.Lookup{{Segment: snapAlpha, ID: memberAda}}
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

func TestProvider_MetadataFormat_PreservedOnDenied(t *testing.T) {
	t.Parallel()

	const segBeta = "beta"

	t.Run("preserves unsupported segment and falls back for supported segment", func(t *testing.T) {
		t.Parallel()

		srv := newStubServer(t)
		srv.sets[snapSetKey] = map[string]bool{memberAda: true}
		srv.sets["seg:{beta}"] = map[string]bool{memberAda: true}
		writeMeta(srv, snapAlpha, 1, "format", "2")
		writeMeta(srv, segBeta, 1, "format", "1")

		prov := metaProvider(t, srv, snapAlpha, segBeta)
		ctx, _ := loggedContext(t)
		require.NoError(t, prov.RefreshMeta(ctx))

		srv.refuse(nameHMGet)
		require.NoError(t, prov.RefreshMeta(ctx))

		assertUnsupportedRefused(t, prov, srv, snapAlpha)

		_, betaFound := prov.MetaOf(segBeta)
		assert.False(t, betaFound)

		_, err := prov.Version(ctx, segBeta)
		require.ErrorIs(t, err, segment.ErrNoVersion)

		before := srv.count("smismember")
		betaLookups := []segment.Lookup{{Segment: segBeta, ID: memberAda}}
		require.NoError(t, prov.Contains(ctx, betaLookups))
		assert.Equal(t, segment.Member, betaLookups[0].State)
		assert.Equal(t, 1, srv.count("smismember")-before)
	})

	t.Run("late supported reply does not undo preserved unsupported state after denial", func(t *testing.T) {
		t.Parallel()

		srv := newStubServer(t)
		srv.sets[snapSetKey] = map[string]bool{memberAda: true}
		writeMeta(srv, snapAlpha, 1, "format", "2")

		client, err := valkey.NewClient(*srv.clientOption())
		require.NoError(t, err)
		t.Cleanup(client.Close)

		late := &lateClient{Client: client, got: make(chan struct{}), release: make(chan struct{})}
		late.calls.Store(-1) // first refresh completes; second refresh holds until after denial

		prov, err := valkeysegment.New(late, &valkeysegment.Options{
			Segments: map[string]valkeysegment.SegmentOptions{
				snapAlpha: {Key: snapSetKey, MetaVersion: true, Snapshot: true},
			},
			KeyPrefix: metaPrefix, Timeout: callTimeout,
		})
		require.NoError(t, err)

		ctx, _ := loggedContext(t)
		require.NoError(t, prov.RefreshMeta(ctx))

		writeMeta(srv, snapAlpha, 2, "format", "1")

		done := make(chan error, 1)

		go func() { done <- prov.RefreshMeta(ctx) }()

		<-late.got

		srv.refuse(nameHMGet)
		require.NoError(t, prov.RefreshMeta(ctx))

		close(late.release)
		require.NoError(t, <-done)

		assertUnsupportedRefused(t, prov, srv, snapAlpha)
	})

	t.Run("retains unsupported format observed before NOPERM in same batch", func(t *testing.T) {
		t.Parallel()

		srv := newStubServer(t)
		srv.sets[snapSetKey] = map[string]bool{memberAda: true}
		srv.sets["seg:{beta}"] = map[string]bool{memberAda: true}
		writeMeta(srv, snapAlpha, 1, "format", "2")
		srv.failHMGet(metaKeyOf(segBeta), replyNoPermHMGet)

		prov := metaProvider(t, srv, snapAlpha, segBeta)
		ctx, _ := loggedContext(t)
		require.NoError(t, prov.RefreshMeta(ctx))

		assertUnsupportedRefused(t, prov, srv, snapAlpha)
		assertMemberReadable(t, prov, srv, segBeta)
	})

	t.Run("retains unsupported format observed after NOPERM in same batch", func(t *testing.T) {
		t.Parallel()

		srv := newStubServer(t)
		srv.sets[snapSetKey] = map[string]bool{memberAda: true}
		srv.sets["seg:{beta}"] = map[string]bool{memberAda: true}
		srv.failHMGet(metaKeyOf(snapAlpha), replyNoPermHMGet)
		writeMeta(srv, segBeta, 1, "format", "2")

		prov := metaProvider(t, srv, snapAlpha, segBeta)
		ctx, _ := loggedContext(t)
		require.NoError(t, prov.RefreshMeta(ctx))

		assertUnsupportedRefused(t, prov, srv, segBeta)
		assertMemberReadable(t, prov, srv, snapAlpha)
	})

	t.Run("preserves prior unsupported state for denied and failed segments while applying batch observations",
		func(t *testing.T) {
			t.Parallel()

			const (
				segGamma = "gamma"
				segDelta = "delta"
			)

			srv := newStubServer(t)
			for _, name := range []string{snapAlpha, segBeta, segGamma, segDelta} {
				srv.sets["seg:{"+name+"}"] = map[string]bool{memberAda: true}
			}

			writeMeta(srv, snapAlpha, 1, "format", "2")
			writeMeta(srv, segBeta, 1, "format", "1")
			writeMeta(srv, segGamma, 1, "format", "2")
			writeMeta(srv, segDelta, 1, "format", "2")

			prov := metaProvider(t, srv, snapAlpha, segBeta, segGamma, segDelta)
			ctx, _ := loggedContext(t)
			require.NoError(t, prov.RefreshMeta(ctx))

			srv.failHMGet(metaKeyOf(snapAlpha), replyNoPermHMGet)
			writeMeta(srv, segBeta, 2, "format", "2")
			writeMeta(srv, segGamma, 2, "format", "1")
			srv.failHMGet(metaKeyOf(segDelta), "-ERR transient failure\r\n")

			require.NoError(t, prov.RefreshMeta(ctx))

			assertUnsupportedRefused(t, prov, srv, snapAlpha)
			assertUnsupportedRefused(t, prov, srv, segBeta)
			assertUnsupportedRefused(t, prov, srv, segDelta)
			assertMemberReadable(t, prov, srv, segGamma)
		})
}

func assertMemberReadable(t *testing.T, prov *valkeysegment.Provider, srv *stubServer, name string) {
	t.Helper()

	before := srv.count("smismember")
	lookups := []segment.Lookup{{Segment: name, ID: memberAda}}
	require.NoError(t, prov.Contains(t.Context(), lookups))
	assert.Equal(t, segment.Member, lookups[0].State)
	assert.Equal(t, 1, srv.count("smismember")-before)
}

func assertUnsupportedRefused(t *testing.T, prov *valkeysegment.Provider, srv *stubServer, name string) {
	t.Helper()

	meta, found := prov.MetaOf(name)
	require.True(t, found)
	assert.True(t, meta.FormatUnsupported)

	before := srv.count("smismember")
	lookups := []segment.Lookup{{Segment: name, ID: memberAda}}
	require.NoError(t, prov.Contains(t.Context(), lookups))
	assert.Equal(t, segment.Unknown, lookups[0].State)
	assert.Equal(t, 0, srv.count("smismember")-before)

	_, err := prov.Version(t.Context(), name)
	require.ErrorIs(t, err, valkeysegment.ErrUnsupportedFormat)

	_, err = prov.Size(t.Context(), name)
	require.ErrorIs(t, err, valkeysegment.ErrUnsupportedFormat)

	var memErr error
	for _, err = range prov.Members(t.Context(), name) {
		memErr = err
	}

	require.ErrorIs(t, memErr, valkeysegment.ErrUnsupportedFormat)
}

func TestProvider_RefreshMeta_NoSegments(t *testing.T) {
	t.Parallel()

	srv := newStubServer(t)
	client, err := valkey.NewClient(*srv.clientOption())
	require.NoError(t, err)
	t.Cleanup(client.Close)

	prov, err := valkeysegment.New(client, &valkeysegment.Options{Timeout: callTimeout})
	require.NoError(t, err)
	require.NoError(t, prov.RefreshMeta(t.Context()))
}
