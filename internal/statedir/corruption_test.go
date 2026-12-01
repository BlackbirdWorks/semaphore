package statedir_test

import (
	"io/fs"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/cachestate"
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
