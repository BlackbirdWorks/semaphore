package statedir_test

import (
	"bytes"
	"encoding/json"
	"io/fs"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/cachestate"
)

const (
	legacyStateName   = "manifest.json"
	legacyVersionBody = "semaphore-manifest-state 1\n"
)

func wantLegacy() wantRestored {
	return wantRestored{etag: etagOne, snapshot: snapshotOne, objects: []string{contentAlpha, contentBeta}}
}

// legacyDisk is a cache directory as the previous version wrote it: the state file is manifest.json, the snapshot is
// under the key "manifest", and VERSION names the old layout. It is made from a directory this version wrote, so the
// digest is the one the old reader would have checked.
func legacyDisk(t *testing.T) *memDisk {
	t.Helper()

	disk := newMemDisk()
	run := openStore(t, &memFS{disk: disk, faults: &faults{}}, statedirConfig())
	run.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha, contentBeta))
	run.close()

	raw, ok := disk.read(snapshotName)
	require.True(t, ok)

	var doc map[string]json.RawMessage

	require.NoError(t, json.Unmarshal(raw, &doc))

	doc["manifest"] = doc["snapshot"]
	delete(doc, "snapshot")

	legacy, err := json.Marshal(doc)
	require.NoError(t, err)

	disk.remove(snapshotName)
	disk.write(legacyStateName, legacy)
	disk.write(versionName, []byte(legacyVersionBody))

	return disk
}

func TestStore_LegacyCache(t *testing.T) {
	t.Parallel()

	t.Run(
		"a cache of the previous version is restored without a warning and rewritten by the first save",
		func(t *testing.T) {
			t.Parallel()

			disk := legacyDisk(t)

			var logs bytes.Buffer

			cfg := statedirConfig()
			cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))

			run := openStore(t, &memFS{disk: disk, faults: &faults{}}, cfg)

			restored, err := run.store.Hooks().Restore()
			require.NoError(t, err)
			assertRestored(t, wantLegacy(), restored)
			assert.Empty(t, logs.String(), "nothing is logged for a cache of the previous version")

			// the same content is saved again: the new file is written even though nothing changed
			run.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha, contentBeta))
			run.close()

			names := disk.names()
			assert.Contains(t, names, snapshotName)
			assert.NotContains(t, names, legacyStateName, "the file of the previous version is removed")

			version, _ := disk.read(versionName)
			assert.Equal(t, legacyVersionBody, string(version), "a VERSION that is ours is left as it is")

			again, _, err := restoreOf(t, &memFS{disk: disk, faults: &faults{}})
			require.NoError(t, err)
			assertRestored(t, wantLegacy(), again)
			assert.Empty(t, logs.String())
		},
	)

	t.Run("snapshot.json wins over a legacy file left behind", func(t *testing.T) {
		t.Parallel()

		disk := legacyDisk(t)
		run := openStore(t, &memFS{disk: disk, faults: &faults{}}, statedirConfig())
		run.saveAndFlush(persistOf(etagTwo, snapshotTwo, contentAlpha))
		run.close()

		disk.write(legacyStateName, []byte("{}"))

		restored, _, err := restoreOf(t, &memFS{disk: disk, faults: &faults{}})
		require.NoError(t, err)
		assertRestored(t, wantRestored{etag: etagTwo, snapshot: snapshotTwo, objects: []string{contentAlpha}}, restored)
	})

	t.Run("a damaged file of the previous version starts empty, no error", func(t *testing.T) {
		t.Parallel()

		disk := legacyDisk(t)
		disk.write(legacyStateName, []byte(`{"version":1,"manifest":"AAAA"}`))

		restored, _, err := restoreOf(t, &memFS{disk: disk, faults: &faults{}})
		require.ErrorIs(t, err, cachestate.ErrNothingRestored)
		assert.Nil(t, restored)
	})
}

func TestStore_LegacyCacheRemovalFails(t *testing.T) {
	t.Parallel()

	disk := legacyDisk(t)

	var logs bytes.Buffer

	cfg := statedirConfig()
	cfg.Logger = slog.New(slog.NewTextHandler(&logs, nil))

	fsys := &memFS{disk: disk, faults: &faults{failRemove: map[string]error{legacyStateName: fs.ErrPermission}}}
	run := openStore(t, fsys, cfg)

	_, err := run.store.Hooks().Restore()
	require.NoError(t, err)

	run.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha))
	run.saveAndFlush(persistOf(etagTwo, snapshotTwo, contentAlpha, contentBeta))
	run.close()

	assert.Contains(t, disk.names(), snapshotName, "the save succeeded")
	assert.Contains(t, disk.names(), legacyStateName, "the file stays")
	assert.Equal(t, 1, strings.Count(logs.String(), "could not be removed"), "logged once, at WARN")
	assert.Contains(t, logs.String(), "level=WARN")
	assert.Contains(t, logs.String(), legacyStateName)
	assert.Contains(t, logs.String(), "permission denied")
	assert.Equal(t, 1, fsys.faults.count("remove "+legacyStateName), "tried once")

	restored, _, err := restoreOf(t, &memFS{disk: disk, faults: &faults{}})
	require.NoError(t, err)
	assertRestored(
		t,
		wantRestored{etag: etagTwo, snapshot: snapshotTwo, objects: []string{contentAlpha, contentBeta}},
		restored,
	)
}
