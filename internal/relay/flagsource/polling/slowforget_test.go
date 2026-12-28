package polling_test

import (
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// abortPass lets the next pass be abandoned at its bound while the read of b still runs: the read of a flag set file
// takes most of the bound, then the read of c hangs.
func abortPass(t *testing.T, store *hangStore, run *hangRun) {
	t.Helper()

	cSet := setsPrefix + "c.yaml"

	run.drain()
	store.hang(cSet, hangSlowHonour, "")
	// shorter than a read bound, which is 30 s; with the wait for c it is longer than the bound of the pass
	store.takes(cSet, 20*time.Second)
	store.hang(fileC, hangHonour, "")
	store.put(cSet, setOnlyC+"# changed\n")
	store.put(fileC, flagFile(30))

	for event := range run.out {
		if event.Kind == flagsource.KindPass {
			break
		}
	}

	synctest.Wait()
	require.Contains(t, run.src.Stats().LastError, "abandoned")
	store.hang(cSet, 0, "")
	store.hang(fileC, 0, "")
}

// linesNaming counts the log lines with the message that name the object.
func linesNaming(run *hangRun, message, key string) int {
	count := 0

	for _, line := range run.logs.lines(message) {
		if strings.Contains(line, key) {
			count++
		}
	}

	return count
}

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
		// passTimeout is the bound of one pass; zero is the default
		passTimeout time.Duration
		mode        hangMode
		// onlyNamed makes the flag set file that its source names by its key the only one that names the slow object
		onlyNamed bool
		// aborted makes a pass that is abandoned come before remove
		aborted        bool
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
			// the abandoned pass noted b as slow and told nothing; b is forgotten after its read ends
			name: "an abandoned pass saw it before the flag set file names it no more", mode: hangIgnore,
			passTimeout: 40 * time.Second, aborted: true,
			remove: func(h *hangStore) {
				h.put(abSet, setAOnly)
				h.hang(fileB, 0, "")
				h.answer()
			},
			restore: func(*hangStore) {}, wantWarnings: 1,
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
				run := runHangTuned(t, store, time.Time{}, hangPoll, 4, tt.passTimeout, tt.more...)
				// deferred so that a failed require leaves no goroutine blocked in the bubble; stop runs first
				defer store.answer()
				defer run.stop(t)

				warned := func() int { return linesNaming(run, warning, fileB) }

				synctest.Wait()
				run.drain()

				store.put(fileB, flagFile(20))
				store.hang(fileB, tt.mode, flagFile(2))

				time.Sleep(2 * hangPoll)
				synctest.Wait()
				require.Equal(t, 1, warned())
				require.Equal(t, 1, run.src.Stats().SlowObjects)

				if tt.aborted {
					abortPass(t, store, run)
				}

				tt.remove(store)
				time.Sleep(settled)
				synctest.Wait()
				assert.Equal(t, tt.wantRemembered, run.src.Stats().SlowObjects)

				tt.restore(store)
				time.Sleep(settled)
				synctest.Wait()
				assert.Equal(t, tt.wantWarnings, warned())
			})
		})
	}
}
