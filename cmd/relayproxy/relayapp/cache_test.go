package relayapp_test

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/internal/manifestreader/statedir"
)

var errDiskGone = errors.New("the disk is gone")

// brokenFS is a cache directory file system whose writes never finish: every rename fails. The second open is the
// one of the write that follows a failed write, so it tells that the status of the first failure is recorded.
type brokenFS struct {
	statedir.FS

	reopened chan struct{}
	opens    int
	mu       sync.Mutex
}

//nolint:ireturn // implements the FS seam, which returns an interface
func (b *brokenFS) Open(dir string) (statedir.Root, error) {
	root, err := b.FS.Open(dir)
	if err != nil {
		return nil, err
	}

	b.mu.Lock()
	b.opens++

	if b.opens == 2 {
		close(b.reopened)
	}

	b.mu.Unlock()

	return &brokenRoot{Root: root}, nil
}

type brokenRoot struct{ statedir.Root }

func (*brokenRoot) Rename(string, string) error { return errDiskGone }

// removeObject deletes the object of a content from the store: the manifest still lists it, and the download fails.
func (s *store) removeObject(content string) {
	s.t.Helper()

	key, err := controlplane.ObjectKey(controlplane.ChecksumOf([]byte(content)), controlplane.FormatYAML)
	require.NoError(s.t, err)
	require.NoError(s.t, os.Remove(filepath.Join(s.dir, key)))
}

// The write of the cache directory is off the path of the swap: with the disk held in the middle of a write, the next
// generations are applied and served all the same.
func TestRunAppliesGenerationsWhileTheStateWriteIsHeld(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// published are the values of the generations published while the write is held, in order
		published       []int
		wantStatus      int
		wantValue       float64
		wantGenerations int
	}{
		{name: "one generation", published: []int{5}, wantStatus: http.StatusOK, wantValue: 5, wantGenerations: 1},
		{
			name: "two generations, the last one is served", published: []int{5, 6}, wantStatus: http.StatusOK,
			wantValue: 6, wantGenerations: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			held := &heldFS{
				FS: statedir.NewOSFS(), entered: make(chan struct{}), release: make(chan struct{}),
				closed: make(chan struct{}),
			}
			rig := startRelay(t, &rigOptions{
				stateFS: held, flags: []string{"--cache-dir=" + filepath.Join(t.TempDir(), "state")},
			})

			// registered after the rig: it runs first, the held write ends and the writer is joined before the
			// directory goes
			t.Cleanup(func() {
				close(held.release)

				select {
				case <-held.closed:
				case <-time.After(waitBound):
					assert.Fail(t, "the state writer was not joined")
				}
			})

			rig.awaitGeneration(1)

			select {
			case <-held.entered:
			case <-time.After(waitBound):
				require.FailNow(t, "no state write started", rig.stderr.String())
			}

			// the disk does not answer: the next generations are still applied, and served
			for index, value := range tt.published {
				rig.store.publish(value)

				if index == 0 {
					rig.poll()
				} else {
					rig.pollNext(rig.store.gen)
				}
			}

			assert.Len(t, tt.published, tt.wantGenerations)

			status, value := rig.evaluate(tenantKey)
			assert.Equal(t, tt.wantStatus, status)
			assert.InDelta(t, tt.wantValue, value, 0, "the last generation published while the write is held is served")
		})
	}
}
