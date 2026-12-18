package cache_test

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/cache"
	"github.com/blackbirdworks/semaphore/internal/notification"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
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
