package polling_test

import (
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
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

	const (
		namedSet = "named/n.yaml"
		setNamed = "apiKeys: [key-n]\nflags:\n  - {key: flags/b.yaml}\n"
	)

	abSet := setsPrefix + "ab.yaml"
	// the flag set file is replaced by one that cannot be used: what it names is not known
	broken := func(body string) func(*hangStore) {
		return func(h *hangStore) { h.put(abSet, body) }
	}
	deny := func(h *hangStore, denied bool) {
		h.mu.Lock()
		defer h.mu.Unlock()

		h.denied[abSet] = denied
	}
	unlist := func(h *hangStore, prefix string, err error) {
		h.mu.Lock()
		defer h.mu.Unlock()

		h.unlisted, h.failErr = prefix, err
	}
	whole := func(h *hangStore) { h.put(abSet, setBoth) }

	tests := []struct {
		remove  func(*hangStore)
		restore func(*hangStore)
		name    string
		more    []polling.SourceSpec
		mode    hangMode
		// onlyNamed makes the flag set file that its source names by its key the only one that names the slow object
		onlyNamed      bool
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
		{
			name: "a prefix listing of the flag set file fails", mode: hangHonour,
			remove: func(h *hangStore) {
				unlist(h, "extra/", &objectstore.FetchError{
					Err: errDown, Reason: objectstore.ReasonError, Retryable: true,
				})
				h.put(abSet, setAOnly+"  - {prefix: extra/}\n")
			},
			restore: func(h *hangStore) {
				unlist(h, "", nil)
				whole(h)
			},
			wantRemembered: 1, wantWarnings: 1,
		},
		{
			name: "the flag set file is refused", mode: hangHonour,
			remove: func(h *hangStore) {
				deny(h, true)
				h.put(abSet, setAOnly)
			},
			restore: func(h *hangStore) {
				deny(h, false)
				whole(h)
			},
			wantRemembered: 1, wantWarnings: 1,
		},
		{
			name: "the flag set file is empty", mode: hangHonour, remove: broken(""), restore: whole,
			wantRemembered: 1, wantWarnings: 1,
		},
		{
			name: "the flag set file is too large", mode: hangHonour,
			remove: broken(setAOnly + strings.Repeat("#", polling.DefaultMaxSetFileBytes)), restore: whole,
			wantRemembered: 1, wantWarnings: 1,
		},
		{
			name: "the flag set file does not parse", mode: hangHonour, remove: broken("flags: [\n"), restore: whole,
			wantRemembered: 1, wantWarnings: 1,
		},
		{
			name: "a flag set file named by its key is not found any more", mode: hangHonour,
			more: []polling.SourceSpec{{Connection: connSrc, Key: namedSet}}, onlyNamed: true,
			remove:         func(h *hangStore) { h.remove(namedSet) },
			restore:        func(h *hangStore) { h.put(namedSet, setNamed) },
			wantRemembered: 1, wantWarnings: 1,
		},
		{
			// the file is gone from the listing and the only read of the pass, of the other flag set, fails
			name: "the connection cannot be read", mode: hangHonour,
			remove: func(h *hangStore) {
				h.hang(fileC, hangDeadline, "")
				h.put(fileC, flagFile(30))
				h.remove(abSet)
			},
			restore: whole, wantRemembered: 1, wantWarnings: 1,
		},
		{
			name: "the request limit cuts the pass", mode: hangHonour,
			remove: func(h *hangStore) {
				h.hang(fileC, hangLimited, "")
				h.put(fileC, flagFile(30))
				h.put(abSet, setAOnly)
			},
			// the limit stays, so that no pass which already runs forgets the object after the check above
			restore:        whole,
			wantRemembered: 1, wantWarnings: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				files := hangFiles()
				if tt.more != nil {
					files[namedSet] = setNamed
				}

				if tt.onlyNamed {
					files[abSet] = setAOnly
				}

				store := newHangStore(files)
				run := runHangWith(t, store, time.Time{}, hangPoll, 4, tt.more...)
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
