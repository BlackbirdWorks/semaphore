package admintest_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin/admintest"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

const metaHash = "p:{s}:meta"

// TestFake_Renew: only the holder's token renews, and a missing lock is not renewed.
func TestFake_Renew(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		holder   string
		token    string
		wantHeld bool
	}{
		{name: "the holder", holder: token, token: token, wantHeld: true},
		{name: "another token", holder: "other", token: token, wantHeld: false},
		{name: "no lock", holder: "", token: token, wantHeld: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := admintest.New()
			if tt.holder != "" {
				store.Put(lock, tt.holder)
			}

			held, err := store.Renew(t.Context(), lock, tt.token, time.Minute)
			require.NoError(t, err)
			assert.Equal(t, tt.wantHeld, held)
		})
	}
}

// TestFake_guardedWrites: the pending mark and the announcement are written under the lock of the token only, and
// Holder and Put show the lock key.
func TestFake_guardedWrites(t *testing.T) {
	t.Parallel()

	const version = "p:{s}:version"

	tests := []struct {
		name        string
		holder      string
		wantErr     error
		wantVersion string
		wantMark    string
	}{
		{name: "held by the token", holder: token, wantVersion: "v1", wantMark: "m1"},
		{name: "held by another", holder: "other", wantErr: segmentadmin.ErrNotHeld},
		{name: "not held", wantErr: segmentadmin.ErrNotHeld},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := admintest.New()
			guard := &segmentadmin.Guard{Lock: lock, Token: token}

			if tt.holder != "" {
				store.Put(lock, tt.holder)
			}

			holder, held := store.Holder(lock)
			assert.Equal(t, [2]any{tt.holder, tt.holder != ""}, [2]any{holder, held})

			require.ErrorIs(t, store.Announce(t.Context(), guard, version, "v1"), tt.wantErr)

			previous, err := store.SetPending(t.Context(), guard, metaHash, "m1")
			require.ErrorIs(t, err, tt.wantErr)
			assert.Empty(t, previous)

			got, _ := store.Holder(version)
			assert.Equal(t, tt.wantVersion, got)

			fields, _, err := store.Fields(t.Context(), metaHash)
			require.NoError(t, err)
			assert.Equal(t, tt.wantMark != "", len(fields) == 1)

			require.ErrorIs(t, store.ClearPending(t.Context(), guard, metaHash, "m1"), tt.wantErr)

			fields, _, err = store.Fields(t.Context(), metaHash)
			require.NoError(t, err)
			assert.Empty(t, fields, "the mark of the holder is cleared, and no other was ever set")
		})
	}
}

// TestFake_LinkMeta: the hash at a key is read from the link.
func TestFake_LinkMeta(t *testing.T) {
	t.Parallel()

	store := admintest.New()
	store.LinkMeta(func(key string) map[string]string {
		if key == metaHash {
			return map[string]string{"version": "3"}
		}

		return nil
	})

	fields, _, err := store.Fields(t.Context(), metaHash)
	require.NoError(t, err)
	assert.Equal(t, []segmentadmin.Field{{Name: "version", Value: "3"}}, fields)

	none, _, err := store.Fields(t.Context(), "p:{s}:other")
	require.NoError(t, err)
	assert.Empty(t, none)
}

// TestFake_Unseed: members are removed and counted once.
func TestFake_Unseed(t *testing.T) {
	t.Parallel()

	store := admintest.New()

	_, err := store.Seed(t.Context(), tmp, []string{"a", "b", "c"}, time.Hour)
	require.NoError(t, err)

	removed, err := store.Unseed(t.Context(), tmp, []string{"a", "x", "a"})
	require.NoError(t, err)
	assert.Equal(t, int64(1), removed)
	assert.Equal(t, []string{"b", "c"}, store.Members(tmp))
}

// TestFake_EachKey_visitPanic: a panic of visit is an error that wraps panicguard.ErrPanic and never shows the value,
// as the contract of [segmentadmin.Inspector] says for every store.
func TestFake_EachKey_visitPanic(t *testing.T) {
	t.Parallel()

	const panicked = "visit failed"

	fake := admintest.New()
	_, err := fake.SetKeys(t.Context(), []string{"p:a"})
	require.NoError(t, err)

	err = fake.EachKey(t.Context(), "p:", func([]string) error { panic(panicked) })

	require.ErrorIs(t, err, panicguard.ErrPanic)
	assert.NotContains(t, err.Error(), panicked)
}
