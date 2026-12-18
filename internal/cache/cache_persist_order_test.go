package cache_test

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/cache"
	"github.com/blackbirdworks/semaphore/internal/notification"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
)

// A reload that is followed by a newer one never leaves its own flags in the persistent file: the file holds the
// flags of the last reload once every persist is over, however the writes of rapid reloads are scheduled.
func TestCacheManagerPersistKeepsTheNewestReload(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		reloads int
	}{
		{name: "two rapid reloads", reloads: 2},
		{name: "many rapid reloads", reloads: 60},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			path := filepath.Join(t.TempDir(), persistYaml)
			mgr := cache.New(notification.NewDispatcher([]notifier.Notifier{}), path, nil)

			base := persistFlags(t)
			last := ""

			for i := range tt.reloads {
				flags := map[string]dto.DTO{}
				for key, flag := range base {
					flags[key+"-"+strconv.Itoa(i)] = flag
				}

				last = "f-" + strconv.Itoa(i)

				mgr.UpdateCache(t.Context(), flags, false)
			}

			mgr.Close() // waits for every persist

			data, err := os.ReadFile(path)
			require.NoError(t, err)

			written := map[string]dto.DTO{}
			require.NoError(t, yaml.Unmarshal(data, &written))
			assert.Contains(t, written, last, "the file holds the last reload")
			assert.Len(t, written, 1)
		})
	}
}

// A manager without a notification service reloads and asks for the changes to be notified: nobody is told, and
// nothing panics.
func TestCacheManagerUpdateWithoutNotificationService(t *testing.T) {
	t.Parallel()

	mgr := cache.New(nil, "", nil)

	assert.NotPanics(t, func() { mgr.UpdateCache(t.Context(), persistFlags(t), true) })

	_, err := mgr.GetFlag("f")
	require.NoError(t, err)
	mgr.Close()
}

// The persistent file never goes back to an older snapshot: once a snapshot was attempted, no older one is written,
// whether the attempt succeeded or failed. A failed attempt of the newest snapshot leaves the previous file.
func TestCacheManagerPersistNeverWritesOlderAfterNewer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// failFrom is the first snapshot whose write fails (0: none fails).
		failFrom int
	}{
		{name: "newest write succeeds", failFrom: 0},
		{name: "newest write fails", failFrom: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				mu      sync.Mutex
				written []int
			)

			entered := make(chan struct{})
			release := make(chan struct{})

			var once sync.Once

			write := func(_ string, data []byte, _ os.FileMode) error {
				var flags map[string]dto.DTO

				err := yaml.Unmarshal(data, &flags)
				if err != nil {
					return err
				}

				snapshot := 0

				for key := range flags {
					snapshot, err = strconv.Atoi(strings.TrimPrefix(key, "f-"))
					if err != nil {
						return err
					}
				}

				// the first write holds the persist mutex until the others are queued behind it
				once.Do(func() {
					close(entered)
					<-release
				})

				mu.Lock()

				written = append(written, snapshot)
				mu.Unlock()

				if tt.failFrom != 0 && snapshot >= tt.failFrom {
					return syscall.ENOSPC
				}

				return nil
			}

			mgr := cache.New(nil, filepath.Join(t.TempDir(), persistYaml), nil, cache.WithFileWriter(write))
			base := persistFlags(t)

			snapshot := func(i int) map[string]flagdef.Flag {
				flags := map[string]dto.DTO{"f-" + strconv.Itoa(i): base["f"]}
				cm := cache.NewInMemoryCache(flagdef.NewService(), nil)
				cm.Init(flags)

				return cm.All()
			}

			mgr.PersistCache(t.Context(), nil, snapshot(1))
			<-entered
			mgr.PersistCache(t.Context(), nil, snapshot(2))
			mgr.PersistCache(t.Context(), nil, snapshot(3))
			close(release)
			mgr.Close() // waits for every persist

			mu.Lock()
			defer mu.Unlock()

			assert.IsIncreasing(t, written, "no older snapshot is written after a newer one")
			assert.Equal(t, 3, written[len(written)-1], "the newest snapshot is the last one attempted")
		})
	}
}
