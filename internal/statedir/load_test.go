package statedir_test

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"io/fs"
	"log/slog"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/cachestate"
	"github.com/blackbirdworks/semaphore/internal/statedir"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	legacyStateName   = "manifest.json"
	legacyVersionBody = "semaphore-manifest-state 1\n"
)

func flipByte(data []byte) []byte {
	out := append([]byte(nil), data...)
	out[len(out)/2] ^= 0xff

	return out
}

func TestStore_RestoreIgnoresWhatDoesNotVerify(t *testing.T) {
	t.Parallel()

	const (
		alpha = `{contentAlpha:1}`
		beta  = `{contentBeta:2}`
		gamma = `{"gamma":3}`
	)

	full := wantRestored{etag: etagOne, snapshot: snapshotOne, objects: []string{alpha, beta, gamma}}
	without := func(content string) wantRestored {
		out := full
		out.objects = nil

		for _, obj := range full.objects {
			if obj != content {
				out.objects = append(out.objects, obj)
			}
		}

		return out
	}

	snapshotFile := snapshotName

	tests := []struct {
		wantErr       error
		mutate        func(*memDisk)
		name          string
		wantRestore   string
		wantObjects   wantRestored
		wantDiscarded int
	}{
		{
			name: "intact", mutate: func(*memDisk) {},
			wantRestore: cachestate.RestoreRestored, wantObjects: full,
		},
		{
			name: "an object truncated", wantRestore: cachestate.RestorePartial, wantDiscarded: 1,
			wantObjects: without(beta),
			mutate: func(d *memDisk) {
				data, _ := d.read(objectFile(beta))
				d.write(objectFile(beta), data[:len(data)/2])
			},
		},
		{
			name: "an object emptied", wantRestore: cachestate.RestorePartial, wantDiscarded: 1,
			wantObjects: without(beta),
			mutate:      func(d *memDisk) { d.write(objectFile(beta), nil) },
		},
		{
			name: "an object with a flipped byte", wantRestore: cachestate.RestorePartial, wantDiscarded: 1,
			wantObjects: without(gamma),
			mutate: func(d *memDisk) {
				data, _ := d.read(objectFile(gamma))
				d.write(objectFile(gamma), flipByte(data))
			},
		},
		{
			name: "an object missing", wantRestore: cachestate.RestorePartial, wantDiscarded: 1,
			wantObjects: without(alpha),
			mutate:      func(d *memDisk) { d.remove(objectFile(alpha)) },
		},
		{
			name: "the content of one object under the name of another", wantRestore: cachestate.RestorePartial,
			wantDiscarded: 1, wantObjects: without(alpha),
			mutate: func(d *memDisk) {
				data, _ := d.read(objectFile(beta))
				d.write(objectFile(alpha), data)
			},
		},
		{
			name: "all objects gone: the snapshot alone is restored", wantRestore: cachestate.RestorePartial,
			wantDiscarded: 3, wantObjects: wantRestored{etag: etagOne, snapshot: snapshotOne},
			mutate: func(d *memDisk) {
				for _, obj := range full.objects {
					d.remove(objectFile(obj))
				}
			},
		},
		{
			name: "files nobody wrote are ignored", wantRestore: cachestate.RestoreRestored, wantObjects: full,
			mutate: func(d *memDisk) {
				d.write("objects/README", []byte("hello"))
				d.write(objectFile("orphan"), []byte("orphan"))
				d.write(tmpLeftover, []byte("half"))
			},
		},
		{
			name:        "snapshot copy with a flipped byte",
			wantRestore: cachestate.RestoreEmpty,
			wantErr:     cachestate.ErrNothingRestored,
			wantObjects: nothingRestored(),
			mutate: func(d *memDisk) {
				data, _ := d.read(snapshotFile)
				d.write(snapshotFile, flipByte(data))
			},
		},
		{
			name:        "snapshot copy truncated",
			wantRestore: cachestate.RestoreEmpty,
			wantErr:     cachestate.ErrNothingRestored,
			wantObjects: nothingRestored(),
			mutate: func(d *memDisk) {
				data, _ := d.read(snapshotFile)
				d.write(snapshotFile, data[:len(data)/2])
			},
		},
		{
			name:        "snapshot copy that is not json",
			wantRestore: cachestate.RestoreEmpty,
			wantErr:     cachestate.ErrNothingRestored,
			wantObjects: nothingRestored(),
			mutate:      func(d *memDisk) { d.write(snapshotFile, []byte("not json")) },
		},
		{
			name:        "snapshot copy with another etag but the old digest",
			wantRestore: cachestate.RestoreEmpty,
			wantErr:     cachestate.ErrNothingRestored,
			wantObjects: nothingRestored(),
			mutate: func(d *memDisk) {
				data, _ := d.read(snapshotFile)
				d.write(snapshotFile, []byte(strings.Replace(string(data), `\"e1\"`, `\"e2\"`, 1)))
			},
		},
		{
			name:        "snapshot copy missing",
			wantRestore: cachestate.RestoreEmpty,
			wantErr:     cachestate.ErrNothingRestored,
			wantObjects: nothingRestored(),
			mutate:      func(d *memDisk) { d.remove(snapshotFile) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			disk := newMemDisk()
			fsys := &memFS{disk: disk, faults: &faults{}}

			first := openStore(t, fsys, statedirConfig())
			first.saveAndFlush(persistOf(etagOne, snapshotOne, alpha, beta, gamma))
			first.close()

			tt.mutate(disk)

			restored, status, err := restoreOf(t, fsys)

			assert.Equal(t, tt.wantRestore, status.Restore)
			assert.Equal(t, tt.wantDiscarded, status.DiscardedObjects)

			assertRestore(t, tt.wantObjects, tt.wantErr, restored, err)
		})
	}
}

func TestStore_RestoreOfAnUnreadableDirectory(t *testing.T) {
	t.Parallel()

	const alpha = `{contentAlpha:1}`

	tests := []struct {
		wantErr      error
		failRead     map[string]error
		name         string
		wantRestore  string
		wantRestored wantRestored
	}{
		{
			name: "the snapshot copy cannot be read", failRead: map[string]error{snapshotName: fs.ErrPermission},
			wantRestore: cachestate.RestoreFailed, wantErr: fs.ErrPermission, wantRestored: nothingRestored(),
		},
		{
			name:         "one object cannot be read: it is fetched again",
			failRead:     map[string]error{objectFile(alpha): syscall.EIO},
			wantRestore:  cachestate.RestorePartial,
			wantRestored: wantRestored{etag: etagOne, snapshot: snapshotOne},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			disk := newMemDisk()
			fsys := &memFS{disk: disk, faults: &faults{}}

			first := openStore(t, fsys, statedirConfig())
			first.saveAndFlush(persistOf(etagOne, snapshotOne, alpha))
			first.close()

			broken := &memFS{disk: disk, faults: &faults{failRead: tt.failRead}}
			restored, status, err := restoreOf(t, broken)

			assert.Equal(t, tt.wantRestore, status.Restore)

			assertRestore(t, tt.wantRestored, tt.wantErr, restored, err)
		})
	}
}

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

	var doc map[string]jsontext.Value

	require.NoError(t, jsonv2.Unmarshal(raw, &doc, jsonkit.Lenient()))

	doc["manifest"] = doc["snapshot"]
	delete(doc, "snapshot")

	legacy, err := jsonv2.Marshal(doc, jsonkit.Wire())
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

			run := openStore(
				t,
				&memFS{disk: disk, faults: &faults{}},
				statedirConfig(),
				slog.New(slog.NewTextHandler(&logs, nil)),
			)

			restored, err := run.store.Hooks().Restore(t.Context())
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

	fsys := &memFS{disk: disk, faults: &faults{failRemove: map[string]error{legacyStateName: fs.ErrPermission}}}
	run := openStore(t, fsys, statedirConfig(), slog.New(slog.NewTextHandler(&logs, nil)))

	_, err := run.store.Hooks().Restore(t.Context())
	require.NoError(t, err)

	run.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha))
	run.saveAndFlush(persistOf(etagTwo, snapshotTwo, contentAlpha, contentBeta))
	run.close()

	assert.Contains(t, disk.names(), snapshotName, "the save succeeded")
	assert.Contains(t, disk.names(), legacyStateName, "the file stays")
	assert.Equal(t, 1, strings.Count(logs.String(), "could not be removed"), "logged once, at WARN")
	assert.Contains(t, logs.String(), "level=WARN")
	assert.Contains(t, logs.String(), "component=statedir", "the writer logs with its component")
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

// TestStore_RestoreDiscardsWhatIsNotWhatItWasSaved runs on the seam: a name that is not a regular file, a file above
// its limit and lists above their bounds are discarded, never read past their limit.
func TestStore_RestoreDiscardsWhatIsNotWhatItWasSaved(t *testing.T) {
	t.Parallel()

	tests := []struct {
		damage       func(*memDisk)
		name         string
		wantRestore  string
		wantRestored wantRestored
		wantErr      error
		cfg          statedir.Config
	}{
		{
			name: "an object that is not a regular file", wantRestore: cachestate.RestorePartial,
			damage:       func(d *memDisk) { d.irregular[objectFile(contentBeta)] = true },
			wantRestored: wantRestored{etag: etagOne, snapshot: snapshotOne, objects: []string{contentAlpha}},
		},
		{
			name: "an object larger than its recorded size", wantRestore: cachestate.RestorePartial,
			damage:       func(d *memDisk) { d.write(objectFile(contentBeta), []byte(strings.Repeat("b", 1<<20))) },
			wantRestored: wantRestored{etag: etagOne, snapshot: snapshotOne, objects: []string{contentAlpha}},
		},
		{
			name: "an object smaller than its recorded size", wantRestore: cachestate.RestorePartial,
			damage:       func(d *memDisk) { d.write(objectFile(contentBeta), []byte("b")) },
			wantRestored: wantRestored{etag: etagOne, snapshot: snapshotOne, objects: []string{contentAlpha}},
		},
		{
			name:         "a snapshot copy that is not a regular file",
			wantRestore:  cachestate.RestoreEmpty,
			wantErr:      cachestate.ErrNothingRestored,
			wantRestored: nothingRestored(),
			damage:       func(d *memDisk) { d.irregular[snapshotName] = true },
		},
		{
			name:         "a snapshot copy above its limit",
			wantRestore:  cachestate.RestoreEmpty,
			wantErr:      cachestate.ErrNothingRestored,
			wantRestored: nothingRestored(),
			cfg:          statedir.Config{MaxSnapshotBytes: 1 << 10, MaxObjects: 4},
			damage:       func(d *memDisk) { d.write(snapshotName, []byte(strings.Repeat("x", 1<<20))) },
		},
		{
			name:         "more objects than the bound",
			wantRestore:  cachestate.RestoreEmpty,
			wantErr:      cachestate.ErrNothingRestored,
			wantRestored: nothingRestored(),
			cfg:          statedir.Config{MaxObjects: 1},
			damage:       func(*memDisk) {},
		},
		{
			name:         "an object above the object bound",
			wantRestore:  cachestate.RestoreEmpty,
			wantErr:      cachestate.ErrNothingRestored,
			wantRestored: nothingRestored(),
			cfg:          statedir.Config{MaxObjectBytes: 3},
			damage:       func(*memDisk) {},
		},
		{
			name:        "within every bound",
			wantRestore: cachestate.RestoreRestored,
			cfg:         statedir.Config{MaxSnapshotBytes: 1 << 10, MaxObjectBytes: 64, MaxObjects: 2},
			damage:      func(*memDisk) {},
			wantRestored: wantRestored{
				etag:     etagOne,
				snapshot: snapshotOne,
				objects:  []string{contentAlpha, contentBeta},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			disk := newMemDisk()
			fsys := &memFS{disk: disk, faults: &faults{}}

			first := openStore(t, fsys, statedirConfig())
			first.saveAndFlush(persistOf(etagOne, snapshotOne, contentAlpha, contentBeta))
			first.close()

			tt.damage(disk)

			cfg := tt.cfg
			cfg.FS, cfg.Dir = fsys, stateDirName

			store, err := statedir.New(t.Context(), cfg)
			require.NoError(t, err)

			defer func() { require.NoError(t, store.Close()) }()

			restored, err := store.Hooks().Restore(t.Context())
			assert.Equal(t, tt.wantRestore, store.Hooks().StateStatus().Restore)

			require.ErrorIs(t, err, tt.wantErr)

			assert.Equal(t, tt.wantRestored.sorted(), summaryOf(restored))
		})
	}
}

// A restore whose context ended stops before it reads the object files, reports the cause and the failure in the
// status, and leaves the store as it was: a restore with a live context then gives the whole state.
func TestStore_RestoreStopsWithItsContext(t *testing.T) {
	t.Parallel()

	disk := newMemDisk()
	writer := openStore(t, &memFS{disk: disk, faults: &faults{}}, statedirConfig())
	writer.saveAndFlush(persistOf(etagTwo, snapshotTwo, contentAlpha, contentBeta))
	writer.close()

	run := openStore(t, &memFS{disk: disk, faults: &faults{}}, statedirConfig())

	ended, cancel := context.WithCancel(t.Context())
	cancel()

	restored, err := run.store.Hooks().Restore(ended)
	require.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, restored)
	assert.Equal(t, cachestate.RestoreFailed, run.store.Hooks().StateStatus().Restore)

	restored, err = run.store.Hooks().Restore(t.Context())
	require.NoError(t, err)
	assertRestored(
		t,
		wantRestored{etag: etagTwo, snapshot: snapshotTwo, objects: []string{contentAlpha, contentBeta}},
		restored,
	)
}
