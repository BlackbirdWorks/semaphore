package polling_test

import (
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The object whose read reached its bound is told once. It is forgotten, and told again when it is slow again, once no
// flag set names an object that the store holds under its key and no read of it runs.
func TestSource_Stats_SlowObjects(t *testing.T) {
	t.Parallel()

	const (
		warning  = "the read of an object reached its time bound"
		setAOnly = "apiKeys: [key-a]\nflags:\n  - {key: flags/a.yaml}\n"
		// longer than a pass timeout: the read that hangs has ended and more passes ran
		settled = 12 * time.Minute
	)

	abSet := setsPrefix + "ab.yaml"

	tests := []struct {
		remove         func(*hangStore)
		restore        func(*hangStore)
		name           string
		mode           hangMode
		wantRemembered int
		wantWarnings   int
	}{
		{
			name: "the flag set file names it no more", mode: hangHonour,
			remove:       func(h *hangStore) { h.put(abSet, setAOnly) },
			restore:      func(h *hangStore) { h.put(abSet, setBoth) },
			wantWarnings: 2,
		},
		{
			name: "the flag set file is removed", mode: hangHonour,
			remove:       func(h *hangStore) { h.remove(abSet) },
			restore:      func(h *hangStore) { h.put(abSet, setBoth) },
			wantWarnings: 2,
		},
		{
			name: "the object is removed from the store", mode: hangHonour,
			remove:       func(h *hangStore) { h.remove(fileB) },
			restore:      func(h *hangStore) { h.put(fileB, flagFile(30)) },
			wantWarnings: 2,
		},
		{
			name: "the object stays", mode: hangHonour,
			remove: func(*hangStore) {}, restore: func(*hangStore) {},
			wantRemembered: 1, wantWarnings: 1,
		},
		{
			name: "its read still runs", mode: hangIgnore,
			remove:         func(h *hangStore) { h.put(abSet, setAOnly) },
			restore:        func(h *hangStore) { h.put(abSet, setBoth) },
			wantRemembered: 1, wantWarnings: 1,
		},
		{
			name: "the flag set file that names it cannot be read", mode: hangHonour,
			remove: func(h *hangStore) {
				h.hang(abSet, hangHonour, "")
				h.put(abSet, setAOnly)
				h.put(fileC, flagFile(30))
			},
			restore: func(h *hangStore) {
				h.hang(abSet, 0, "")
				h.put(abSet, setBoth)
			},
			// the object and the flag set file, which is slow itself
			wantRemembered: 2, wantWarnings: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				store := newHangStore(hangFiles())
				run := runHang(t, store, time.Time{})
				warned := func() int {
					count := 0

					for _, line := range run.logs.lines(warning) {
						if strings.Contains(line, fileB) {
							count++
						}
					}

					return count
				}

				synctest.Wait()
				run.drain()

				store.put(fileB, flagFile(20))
				store.hang(fileB, tt.mode, flagFile(2))

				time.Sleep(2 * hangPoll)
				synctest.Wait()
				require.Equal(t, 1, warned())
				require.Equal(t, 1, run.src.Stats().SlowObjects)

				tt.remove(store)
				time.Sleep(settled)
				synctest.Wait()
				assert.Equal(t, tt.wantRemembered, run.src.Stats().SlowObjects)

				tt.restore(store)
				time.Sleep(settled)
				synctest.Wait()
				assert.Equal(t, tt.wantWarnings, warned())

				run.stop(t)
				close(store.release)
			})
		})
	}
}
