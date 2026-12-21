package valkeysegment_test

import (
	"bytes"
	"context"
	"log/slog"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/snapshot"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	metaPrefix  = "p:"
	nameHMGet   = "HMGET"
	metaUpdated = "2026-12-01T10:00:00Z"
	// metaBasePairs are the items of the fields that every metadata has.
	metaBasePairs = 8
)

// lateClient lets the first DoMulti read from the server and then holds its reply until the test lets it go: the
// reply is late for the caller, as when a goroutine is descheduled between the read and the write of the state.
type lateClient struct {
	valkey.Client

	got     chan struct{}
	release chan struct{}
	calls   atomic.Int32
	// short drops the replies of the held call: the caller sees a reply that does not fit its commands.
	short bool
}

func metaKeyOf(name string) string { return redisproto.MetaKey(metaPrefix, name) }

// writeMeta stores the metadata that the SDK writes after a change.
func writeMeta(srv *stubServer, name string, version int, extra ...string) {
	pairs := make([]string, 0, len(extra)+metaBasePairs)
	pairs = append(pairs, "version", strconv.Itoa(version), "updatedAt", metaUpdated, "layout", "set", "mode",
		"snapshot")

	srv.setHash(metaKeyOf(name), append(pairs, extra...)...)
}

// metaProvider is a provider with the segments alpha ... (one for each name) that follow the metadata. Every command
// gets the generous callTimeout, not the 100 ms default of the provider: no row here tests the timeout, and under CPU
// starvation (the race detector, a busy host) the stub's first command after Heal has to open the connection again
// (dial, handshake, command) and can take longer than the default. The stub never hangs, so the long timeout costs
// nothing. A row that asserts timeout behaviour builds its provider with a short Timeout of its own.
func metaProvider(tb testing.TB, srv *stubServer, names ...string) *valkeysegment.Provider {
	tb.Helper()

	segs := map[string]valkeysegment.SegmentOptions{}
	for _, name := range names {
		segs[name] = valkeysegment.SegmentOptions{Key: "seg:{" + name + "}", MetaVersion: true, Snapshot: true}
	}

	prov, err := valkeysegment.Dial(
		srv.clientOption(),
		&valkeysegment.Options{
			Segments:  segs,
			KeyPrefix: metaPrefix,
			Timeout:   callTimeout,
			Observer:  nil,
			Atomic:    nil,
			Logger:    nil,
			Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			},
			Now:              nil,
			Reconnects:       nil,
			MissingKey:       "",
			Pipelining:       "",
			MaxIDBytes:       0,
			BlockingPipeline: 0,
			ConnWriteTimeout: 0,
			ConnectTimeout:   0,
			Retry:            false,
		},
	)
	require.NoError(tb, err)

	tb.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), shutdownBound)
		defer cancel()

		require.NoError(tb, prov.Shutdown(ctx))
	})

	return prov
}

func loggedContext(t *testing.T) (context.Context, *bytes.Buffer) {
	t.Helper()

	var logs bytes.Buffer

	return logctx.With(t.Context(), slog.New(slog.NewTextHandler(&logs, nil))), &logs
}

// The version of a segment that follows the metadata is the version and the time of the metadata once RefreshMeta read
// them: it moves with the writer, a version that goes back is another token, the same counter at another time (the
// hash was deleted and written again) is another token, and a segment with no metadata has no version.
func TestProvider_RefreshMeta_Version(t *testing.T) {
	t.Parallel()

	srv := newStubServer(t)
	prov := metaProvider(t, srv, snapAlpha)

	steps := []struct {
		act         func()
		name        string
		wantVersion string
		wantMeta    segment.SDKMeta
		wantFound   bool
	}{
		{name: "before any read", act: func() { writeMeta(srv, snapAlpha, 3) }},
		{
			name: "read", act: func() {}, wantVersion: "m:3:2026-12-01T10:00:00Z", wantFound: true,
			wantMeta: segment.SDKMeta{Version: 3, UpdatedAt: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)},
		},
		{
			name: "the writer changed it, with a count and a mark", act: func() {
				writeMeta(srv, snapAlpha, 4, "members", "12", "pending", "chg-1")
			},
			wantVersion: "m:4:2026-12-01T10:00:00Z", wantFound: true,
			wantMeta: segment.SDKMeta{
				Version: 4, UpdatedAt: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC), Members: 12, HasMembers: true,
				Pending: true,
			},
		},
		{
			name: "a version that goes back is another token", act: func() { writeMeta(srv, snapAlpha, 2) },
			wantVersion: "m:2:2026-12-01T10:00:00Z", wantFound: true,
			wantMeta: segment.SDKMeta{Version: 2, UpdatedAt: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)},
		},
		{
			name: "the same pair read again is the same token", act: func() { writeMeta(srv, snapAlpha, 2) },
			wantVersion: "m:2:2026-12-01T10:00:00Z", wantFound: true,
			wantMeta: segment.SDKMeta{Version: 2, UpdatedAt: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)},
		},
		{
			name: "the same version at another time is another token", act: func() {
				writeMeta(srv, snapAlpha, 2, "updatedAt", "2026-12-01T10:00:07.5Z")
			},
			wantVersion: "m:2:2026-12-01T10:00:07.5Z", wantFound: true,
			wantMeta: segment.SDKMeta{Version: 2, UpdatedAt: time.Date(2026, 12, 1, 10, 0, 7, 500000000, time.UTC)},
		},
		{name: "the metadata is gone", act: func() { srv.removeHash(metaKeyOf(snapAlpha)) }},
	}

	for _, step := range steps {
		step.act()

		if step.name != "before any read" {
			require.NoError(t, prov.RefreshMeta(t.Context()), step.name)
		}

		meta, found := prov.MetaOf(snapAlpha)
		assert.Equal(t, step.wantFound, found, step.name)
		assert.Equal(t, step.wantMeta, meta, step.name)

		version, err := prov.Version(t.Context(), snapAlpha)
		if step.wantVersion == "" {
			require.ErrorIs(t, err, segment.ErrNoVersion, step.name)
			assert.Empty(t, version, step.name)

			continue
		}

		require.NoError(t, err, step.name)
		assert.Equal(t, step.wantVersion, version, step.name)
	}
}

// All the segments that follow the metadata are read in one round trip, whatever their number.
func TestProvider_RefreshMeta_OneRoundTrip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		names []string
	}{
		{name: "one segment", names: []string{"a"}},
		{name: "six segments", names: []string{"a", "b", "c", "d", "e", "f"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newStubServer(t)
			prov := metaProvider(t, srv, tt.names...)

			for i, name := range tt.names {
				writeMeta(srv, name, i+1)
			}

			writes := srv.writes.Load()

			require.NoError(t, prov.RefreshMeta(t.Context()))

			assert.Equal(t, int64(1), srv.writes.Load()-writes, "one write of the client")
			assert.Equal(t, len(tt.names), srv.count("hmget"), "one HMGET for each segment")

			for i, name := range tt.names {
				version, err := prov.Version(t.Context(), name)
				require.NoError(t, err)
				assert.Equal(t, "m:"+strconv.Itoa(i+1)+":"+metaUpdated, version, name)
			}
		})
	}
}

// A metadata that cannot be read is read as none and reported once, without a key or a value in the text.
func TestProvider_RefreshMeta_BadMetadata(t *testing.T) {
	t.Parallel()

	tests := []struct {
		write func(srv *stubServer)
		name  string
	}{
		{
			name: "a version that is not an integer",
			write: func(srv *stubServer) {
				srv.setHash(metaKeyOf(snapAlpha), "version", "secret-not-a-number", "updatedAt", metaUpdated,
					"layout", "set", "mode", "snapshot")
			},
		},
		{
			name:  "a hash with the version only",
			write: func(srv *stubServer) { srv.setHash(metaKeyOf(snapAlpha), "version", "3") },
		},
		{name: "a key of another type", write: func(srv *stubServer) { srv.FailSegment(snapAlpha) }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newStubServer(t)
			prov := metaProvider(t, srv, snapAlpha)

			tt.write(srv)

			err := prov.RefreshMeta(t.Context())
			require.ErrorIs(t, err, redisproto.ErrBadMeta)
			assert.NotContains(t, err.Error(), metaPrefix, "no key in the text")
			assert.NotContains(t, err.Error(), "secret", "no value in the text")

			require.NoError(t, prov.RefreshMeta(t.Context()), "reported once")

			_, found := prov.MetaOf(snapAlpha)
			assert.False(t, found)

			_, err = prov.Version(t.Context(), snapAlpha)
			require.ErrorIs(t, err, segment.ErrNoVersion)

			// readable again, and bad again: reported again
			writeMeta(srv, snapAlpha, 1)
			srv.Heal()
			require.NoError(t, prov.RefreshMeta(t.Context()))

			version, err := prov.Version(t.Context(), snapAlpha)
			require.NoError(t, err)
			assert.Equal(t, "m:1:"+metaUpdated, version)

			tt.write(srv)
			require.ErrorIs(t, prov.RefreshMeta(t.Context()), redisproto.ErrBadMeta)
		})
	}
}

// A definition that declares a version key keeps it: the metadata is not read and not used for it, and a segment of
// another kind (a lookup segment, with no MetaVersion) is left out.
func TestProvider_RefreshMeta_DeclaredVersionWins(t *testing.T) {
	t.Parallel()

	srv := newStubServer(t)
	srv.values[snapVerKey] = "declared"
	writeMeta(srv, snapAlpha, 9)
	writeMeta(srv, "lookup", 9)

	segs := map[string]valkeysegment.SegmentOptions{
		snapAlpha: {Key: snapSetKey, VersionKey: snapVerKey, MetaVersion: true},
		"lookup":  {Key: "seg:{lookup}"},
	}

	prov, err := valkeysegment.Dial(
		srv.clientOption(),
		&valkeysegment.Options{
			Segments:  segs,
			KeyPrefix: metaPrefix,
			Observer:  nil,
			Atomic:    nil,
			Logger:    nil,
			Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			},
			Now:              nil,
			Reconnects:       nil,
			MissingKey:       "",
			Pipelining:       "",
			MaxIDBytes:       0,
			Timeout:          0,
			BlockingPipeline: 0,
			ConnWriteTimeout: 0,
			ConnectTimeout:   0,
			Retry:            false,
		},
	)
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, prov.Shutdown(context.Background())) })

	require.NoError(t, prov.RefreshMeta(t.Context()))
	require.NoError(t, prov.Init(t.Context()))

	version, err := prov.Version(t.Context(), snapAlpha)
	require.NoError(t, err)
	assert.Equal(t, "v:declared", version)
	assert.Zero(t, srv.count("hmget"), "no segment follows the metadata: nothing is read, Init probes nothing")

	_, found := prov.MetaOf(snapAlpha)
	assert.False(t, found)
}

// A user that is denied HMGET keeps the segments as they were before the feature, with one warning that names the
// permission: found by Init, or by the first read when Init did not run.
func TestProvider_RefreshMeta_Denied(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		init     bool
		wantHmgs int
	}{
		{name: "found by Init", init: true, wantHmgs: 1},
		{name: "found by the first read (one batch of two)", init: false, wantHmgs: 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newStubServer(t)
			srv.refuse(nameHMGet)
			writeMeta(srv, snapAlpha, 3)

			prov := metaProvider(t, srv, snapAlpha, "beta")
			ctx, logs := loggedContext(t)

			if tt.init {
				require.NoError(t, prov.Init(ctx))
			}

			for range 3 {
				require.NoError(t, prov.RefreshMeta(ctx))
			}

			require.NoError(t, prov.Init(ctx), "Init again")

			assert.Equal(t, 1, strings.Count(logs.String(), "+hmget"), "one warning that names the permission")
			assert.Equal(t, tt.wantHmgs, srv.count("hmget"), "no read after the denial")

			_, err := prov.Version(ctx, snapAlpha)
			require.ErrorIs(t, err, segment.ErrNoVersion)

			_, found := prov.MetaOf(snapAlpha)
			assert.False(t, found)
		})
	}
}

// Init probes the read of the metadata once, and fails for a failure that is not a denial.
func TestProvider_Init_ProbesTheMetadataRead(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		refuseRaw string
		wantErr   bool
		wantHmgs  int
	}{
		{name: "allowed", wantHmgs: 1},
		{name: "another failure", refuseRaw: "-LOADING the dataset is loading\r\n", wantErr: true, wantHmgs: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newStubServer(t)
			if tt.refuseRaw != "" {
				srv.refuseWith(nameHMGet, tt.refuseRaw)
			}

			prov := metaProvider(t, srv, snapAlpha, "beta")

			err := prov.Init(t.Context())

			if tt.wantErr {
				require.ErrorIs(t, err, valkeysegment.ErrInit)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantHmgs, srv.count("hmget"), "one probe for all the segments")
		})
	}
}

// A store that fails is an error of the version, as a failed GET of a version key is: what was read before stays for
// MetaOf (the status) but is never a fresh token, so the holder cannot conclude that the set is up to date. A pass
// that works ends it. A segment with a wrong reply shape is a protocol error.
func TestProvider_RefreshMeta_StoreFailure(t *testing.T) {
	t.Parallel()

	srv := newStubServer(t)
	prov := metaProvider(t, srv, snapAlpha)
	writeMeta(srv, snapAlpha, 3)

	require.NoError(t, prov.RefreshMeta(t.Context()))

	srv.Fail()

	require.Error(t, prov.RefreshMeta(t.Context()))

	version, err := prov.Version(t.Context(), snapAlpha)
	require.Error(t, err, "the failed read is the version")
	require.NotErrorIs(t, err, segment.ErrNoVersion)
	assert.Empty(t, version, "what was read before is not a fresh token")

	meta, found := prov.MetaOf(snapAlpha)
	assert.True(t, found, "what was read before stays for the status")
	assert.Equal(t, int64(3), meta.Version)
	assert.True(t, meta.Stale, "and says that it is the last good read")

	srv.Heal()
	writeMeta(srv, snapAlpha, 4)
	require.NoError(t, prov.RefreshMeta(t.Context()))

	version, err = prov.Version(t.Context(), snapAlpha)
	require.NoError(t, err)
	assert.Equal(t, "m:4:"+metaUpdated, version)

	meta, _ = prov.MetaOf(snapAlpha)
	assert.False(t, meta.Stale, "a pass that worked ends it")

	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	require.ErrorIs(t, prov.RefreshMeta(canceled), context.Canceled)

	_, err = prov.Version(t.Context(), snapAlpha)
	require.ErrorIs(t, err, context.Canceled, "a pass that did not run is not a fresh token either")

	require.NoError(t, prov.RefreshMeta(t.Context()))

	version, err = prov.Version(t.Context(), snapAlpha)
	require.NoError(t, err)
	assert.Equal(t, "m:4:"+metaUpdated, version)

	srv.answerOnly(nameHMGet, "$3\r\nfoo\r\n")
	require.ErrorIs(t, prov.RefreshMeta(t.Context()), redisproto.ErrBadMeta, "a reply that is not a list")
}

// A provider with no segment that follows the metadata, and one that is closed, read nothing.
func TestProvider_RefreshMeta_NothingToRead(t *testing.T) {
	t.Parallel()

	srv := newStubServer(t)

	prov, err := valkeysegment.Dial(srv.clientOption(), &valkeysegment.Options{
		Segments: map[string]valkeysegment.SegmentOptions{snapAlpha: {Key: snapSetKey}},
		Observer: nil,
		Atomic:   nil,
		Logger:   nil,
		Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		},
		Now:              nil,
		Reconnects:       nil,
		KeyPrefix:        "",
		MissingKey:       "",
		Pipelining:       "",
		MaxIDBytes:       0,
		Timeout:          0,
		BlockingPipeline: 0,
		ConnWriteTimeout: 0,
		ConnectTimeout:   0,
		Retry:            false,
	})
	require.NoError(t, err)

	require.NoError(t, prov.RefreshMeta(t.Context()))
	assert.Zero(t, srv.count("hmget"))
	require.NoError(t, prov.Shutdown(t.Context()))

	closed := metaProvider(t, newStubServer(t), snapAlpha)
	require.NoError(t, closed.Shutdown(t.Context()))
	require.ErrorIs(t, closed.RefreshMeta(t.Context()), valkeysegment.ErrClosed)

	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	live := metaProvider(t, newStubServer(t), snapAlpha)
	require.ErrorIs(t, live.RefreshMeta(canceled), context.Canceled)
}

// A failure of the store does not make a segment with an unreadable metadata readable: it is not reported again when
// the store is back. A field that is not a string is an unreadable metadata too.
func TestProvider_RefreshMeta_BadMetadataSurvivesAFailure(t *testing.T) {
	t.Parallel()

	srv := newStubServer(t)
	prov := metaProvider(t, srv, snapAlpha)

	srv.setHash(metaKeyOf(snapAlpha), "version", "x")
	require.ErrorIs(t, prov.RefreshMeta(t.Context()), redisproto.ErrBadMeta)

	srv.Fail()
	require.Error(t, prov.RefreshMeta(t.Context()))
	srv.Heal()
	require.NoError(t, prov.RefreshMeta(t.Context()), "still the same unreadable metadata: reported once")

	writeMeta(srv, snapAlpha, 1)
	require.NoError(t, prov.RefreshMeta(t.Context()))

	srv.answerOnly(nameHMGet, "*6\r\n:1\r\n:1\r\n:1\r\n:1\r\n:1\r\n:1\r\n")
	require.ErrorIs(t, prov.RefreshMeta(t.Context()), redisproto.ErrBadMeta)
}

// A segment that the SDK writes for the first time has only the pending mark in its hash: that is not malformed and
// reports nothing, the segment has no version yet (pulled at every refresh), and the status shows the mark. The first
// announced change gives it a version.
func TestProvider_RefreshMeta_FirstWriteIsPending(t *testing.T) {
	t.Parallel()

	srv := newStubServer(t)
	prov := metaProvider(t, srv, snapAlpha)

	srv.setHash(metaKeyOf(snapAlpha), "pending", "chg-1")
	require.NoError(t, prov.RefreshMeta(t.Context()), "not reported")

	_, err := prov.Version(t.Context(), snapAlpha)
	require.ErrorIs(t, err, segment.ErrNoVersion)

	meta, found := prov.MetaOf(snapAlpha)
	assert.True(t, found)
	assert.Equal(t, segment.SDKMeta{Pending: true}, meta)

	writeMeta(srv, snapAlpha, 1)
	require.NoError(t, prov.RefreshMeta(t.Context()))

	version, err := prov.Version(t.Context(), snapAlpha)
	require.NoError(t, err)
	assert.Equal(t, "m:1:"+metaUpdated, version)
}

// One segment whose metadata read fails does not touch the others of the same batch: by the class of the reply, a
// failure of the store is an error of the version of that segment alone, a key of another type reads as no metadata
// (reported once) and does not make an outage, and a denial of the command turns the following off for the whole
// provider with one warning (the permission is the user's, not a key's). The others get their fresh tokens.
func TestProvider_RefreshMeta_OneSegmentFailsAlone(t *testing.T) {
	t.Parallel()

	const (
		other     = "beta"
		freshA    = "m:2:" + metaUpdated
		oldB      = "m:1:" + metaUpdated
		storeFail = "-ERR the node of this key is not available\r\n"
		denied    = "-NOPERM this user has no permissions to run the 'hmget' command\r\n"
	)

	tests := []struct {
		wantAlphaErr error
		name         string
		raw          string
		wantAlpha    string
		wantWarnings int
		wantRefresh  bool
		wantBetaFail bool
		wantBetaGone bool
	}{
		{
			name: "a failure of the store for one key", raw: storeFail, wantAlpha: freshA, wantBetaFail: true,
			wantRefresh: true,
		},
		{
			name: "a key of another type in one segment", raw: replyWrongType, wantAlpha: freshA, wantBetaGone: true,
			wantRefresh: true,
		},
		{
			name: "a denial for one key is a denial of the command", raw: denied, wantAlphaErr: segment.ErrNoVersion,
			wantBetaFail: true, wantWarnings: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newStubServer(t)
			prov := metaProvider(t, srv, snapAlpha, other)
			ctx, logs := loggedContext(t)

			writeMeta(srv, snapAlpha, 1)
			writeMeta(srv, other, 1)
			require.NoError(t, prov.RefreshMeta(ctx))

			version, err := prov.Version(ctx, other)
			require.NoError(t, err)
			require.Equal(t, oldB, version)

			writeMeta(srv, snapAlpha, 2)
			writeMeta(srv, other, 2)
			srv.failHMGet("{"+other+"}", tt.raw)

			err = prov.RefreshMeta(ctx)
			if tt.wantRefresh {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantWarnings, strings.Count(logs.String(), "+hmget"), "warnings")

			version, err = prov.Version(ctx, snapAlpha)
			if tt.wantAlphaErr != nil {
				require.ErrorIs(t, err, tt.wantAlphaErr, "alpha")
			} else {
				require.NoError(t, err, "alpha is not affected")
				assert.Equal(t, tt.wantAlpha, version, "alpha has its fresh token")
			}

			version, err = prov.Version(ctx, other)

			switch {
			case tt.wantBetaGone:
				require.ErrorIs(t, err, segment.ErrNoVersion, "beta reads as no metadata")
			case tt.wantBetaFail:
				require.Error(t, err, "beta")
				assert.Empty(t, version, "beta")
			}

			if tt.wantWarnings > 0 {
				return
			}

			// the next good pass clears it, and a key of another type is not reported again
			srv.healHMGet()
			srv.Heal()

			if tt.wantBetaGone {
				require.NoError(t, prov.RefreshMeta(ctx), "reported once")
			} else {
				require.NoError(t, prov.RefreshMeta(ctx))
			}

			version, err = prov.Version(ctx, other)
			require.NoError(t, err)
			assert.Equal(t, "m:2:"+metaUpdated, version, "beta is back")
		})
	}
}

// The real provider under the real holder: an outage of the store while the metadata is read is a failed version for
// the holder (STALE, class version, nothing pulled), and when the store is back the set is pulled if the writer moved
// the version meanwhile, and only then.
func TestProvider_RefreshMeta_HolderGoesStaleInAnOutage(t *testing.T) {
	t.Parallel()

	srv := newStubServer(t)
	prov := metaProvider(t, srv, snapAlpha)
	key := "seg:{" + snapAlpha + "}"

	holder, err := snapshot.New(snapAlpha, prov, snapshot.Options{Missing: "", MaxMembers: 0, MaxBytes: 0})
	require.NoError(t, err)

	srv.setMembers(key, "a")
	writeMeta(srv, snapAlpha, 1)

	steps := []struct {
		act        func()
		name       string
		wantClass  snapshot.Class
		wantPulls  uint64
		wantState  segment.State
		wantStatus segment.Status
		wantFailed bool
	}{
		{
			name: "loaded", act: func() {},
			wantState: segment.Member, wantStatus: segment.StatusHealthy, wantPulls: 1,
		},
		{
			name: "the store fails", act: srv.Fail, wantFailed: true,
			wantState: segment.Member, wantStatus: segment.StatusStale, wantClass: snapshot.ClassVersion, wantPulls: 1,
		},
		{
			name: "back, the writer changed the set meanwhile", act: func() {
				srv.Heal()
				srv.setMembers(key, "b")
				writeMeta(srv, snapAlpha, 2)
			},
			wantState: segment.NotMember, wantStatus: segment.StatusHealthy, wantPulls: 2,
		},
		{
			name:       "down again",
			act:        srv.Fail,
			wantFailed: true,
			wantState:  segment.NotMember,
			wantStatus: segment.StatusStale,
			wantClass:  snapshot.ClassVersion,
			wantPulls:  2,
		},
		{
			name: "back, nothing changed", act: srv.Heal,
			wantState: segment.NotMember, wantStatus: segment.StatusHealthy, wantPulls: 2,
		},
	}

	for _, step := range steps {
		step.act()

		metaErr := prov.RefreshMeta(t.Context())
		holderErr := holder.Refresh(t.Context())

		if step.wantFailed {
			require.Error(t, metaErr, step.name)
			require.Error(t, holderErr, step.name)
		} else {
			require.NoError(t, metaErr, step.name)
			require.NoError(t, holderErr, step.name)
		}

		_, status := holder.Answer("a")
		assert.Equal(t, step.wantStatus, status, step.name)
		assert.Equal(t, step.wantState, holder.Lookup("a"), step.name)
		assert.Equal(t, step.wantClass, holder.Status().LastError, step.name)
		assert.Equal(t, step.wantPulls, holder.Status().Pulls, step.name)
	}
}

func (c *lateClient) DoMulti(ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult {
	results := c.Client.DoMulti(ctx, multi...)

	if c.calls.Add(1) == 1 {
		close(c.got)
		<-c.release

		if c.short {
			return nil
		}
	}

	return results
}

// A read that worked and whose reply is late must not bring the metadata back after another call was denied HMGET:
// the denial turns the following off for good, and the version of the segment is "no metadata" (pulled at every
// refresh) whatever the late reply says. The relay refreshes the metadata of a provider from one pass at a time: this
// is the guard of the state itself.
func TestProvider_RefreshMeta_ALateReplyDoesNotUndoADenial(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		short   bool
	}{
		{name: "the late read worked", short: false, wantErr: nil},
		{name: "the late read failed", short: true, wantErr: valkeysegment.ErrProtocol},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			lateReplyAfterDenial(t, tt.short, tt.wantErr)
		})
	}
}

func lateReplyAfterDenial(t *testing.T, short bool, wantErr error) {
	t.Helper()

	srv := newStubServer(t)
	writeMeta(srv, snapAlpha, 3)

	client, err := valkey.NewClient(*srv.clientOption())
	require.NoError(t, err)
	t.Cleanup(client.Close)

	late := &lateClient{Client: client, got: make(chan struct{}), release: make(chan struct{}), short: short}
	prov, err := valkeysegment.New(late, &valkeysegment.Options{
		Segments: map[string]valkeysegment.SegmentOptions{
			snapAlpha: {Key: "seg:{alpha}", MetaVersion: true, Snapshot: true},
		},
		KeyPrefix: metaPrefix, Timeout: callTimeout,
		Observer: nil,
		Atomic:   nil,
		Logger:   nil,
		Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		},
		Now:              nil,
		Reconnects:       nil,
		MissingKey:       "",
		Pipelining:       "",
		MaxIDBytes:       0,
		BlockingPipeline: 0,
		ConnWriteTimeout: 0,
		ConnectTimeout:   0,
		Retry:            false,
	})
	require.NoError(t, err)

	ctx, logs := loggedContext(t)
	done := make(chan error, 1)

	go func() { done <- prov.RefreshMeta(ctx) }()

	<-late.got // the first read has its reply and is held

	srv.refuse(nameHMGet)
	require.NoError(t, prov.RefreshMeta(ctx), "the denied read")

	close(late.release)

	lateErr := <-done

	if wantErr == nil {
		require.NoError(t, lateErr, "the late read")
	} else {
		require.ErrorIs(t, lateErr, wantErr, "the late read")
	}

	_, err = prov.Version(ctx, snapAlpha)
	require.ErrorIs(t, err, segment.ErrNoVersion)

	_, found := prov.MetaOf(snapAlpha)
	assert.False(t, found, "no metadata is kept after the denial")
	assert.Equal(t, 1, strings.Count(logs.String(), "+hmget"), "one warning")
}
