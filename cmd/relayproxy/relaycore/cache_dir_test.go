package relaycore_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

// directDir is a directory of flag set files for the direct way, with a bootstrap file that reads it.
type directDir struct {
	put      func(string, []byte)
	opts     bootstrap.LoadOptions
	dir      string
	cacheDir string
}

func newDirectDir(t *testing.T, cacheDir string) *directDir {
	t.Helper()

	dir := t.TempDir()
	hookURL, _ := hookServer(t)
	put := filePut(t, dir)

	put("flags/a.yaml", flagsYAML(1))
	put("flagsets/one.yaml", []byte(setFileOne))

	return &directDir{
		dir: dir, cacheDir: cacheDir, put: put, opts: secretOptions(map[string]string{hookEnv: hookURL}),
	}
}

func (d *directDir) doc() string {
	return "version: 2\nconnections:\n  src: {type: file, path: " + d.dir + "}\n" +
		directTail("    - {connection: src, prefix: flagsets/}\n", d.cacheDir)
}

// stop ends a core and waits for its cache directory to be written.
func stop(t *testing.T, harness *rig) {
	t.Helper()

	harness.cancel()

	ctx, cancel := context.WithTimeout(context.Background(), waitBound)
	defer cancel()

	require.NoError(t, harness.core.Shutdown(ctx))
}

// awaitValue waits until the flag set of the key serves the value; the generation is not the point (a restored cache
// starts above 1).
func (r *rig) awaitValue(t *testing.T, key string, want int) {
	t.Helper()

	timeout := time.After(waitBound)

	for {
		got, _ := r.value(key)
		if got == want {
			return
		}

		select {
		case <-r.rounds:
		case <-timeout:
			require.FailNow(t, "the value did not come", "key %s want %d got %v", key, want, got)
		}
	}
}

// Without a cache directory the direct way writes no file at all: not in the working directory, not in the temporary
// directory, however many rounds ran. It runs alone: the working directory and TMPDIR belong to the process.
func TestE2E_DirectWithoutCacheDirCreatesNoFile(t *testing.T) {
	data := newDirectDir(t, "")
	work, tmp := t.TempDir(), t.TempDir()

	t.Chdir(work)
	t.Setenv("TMPDIR", tmp)

	harness := startDirect(t, data.doc(), data.opts, &directStore{})
	harness.awaitGeneration(t, 1)

	data.put("flags/a.yaml", flagsYAML(4))
	harness.poll(t)
	harness.awaitGeneration(t, 2)

	got, _ := harness.value("key-one")
	assert.EqualValues(t, 4, got)

	stop(t, harness)

	for _, dir := range []string{work, tmp} {
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		assert.Empty(t, entries, dir)
	}

	assert.False(t, harness.core.Status().Source.Reader.State.Enabled)
}

// A cache directory that is wiped while the relay runs, one whose files are corrupt at the start, and one that cannot
// be written never stop the relay: what it serves is the content of the store once the store can be reached, and the
// state of the directory says what happened.
func TestE2E_DirectCacheDirFailuresAreNeverFatal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// damage runs between the first run (which wrote the cache) and the second start
		damage func(t *testing.T, cacheDir string)
		// wipe runs while the first core runs
		wipe func(t *testing.T, cacheDir string)
		// check tells what the state of the second core must say
		check func(t *testing.T, state *manifestreader.StateStatus, disabled string)
		name  string
	}{
		{
			name: "the directory is wiped while running",
			wipe: func(t *testing.T, cacheDir string) {
				t.Helper()

				// the directory leaves its place in one step: removing it file by file would race with the write
				require.NoError(t, os.Rename(cacheDir, cacheDir+".gone"))
			},
		},
		{
			name: "a cached file is corrupt at the start",
			damage: func(t *testing.T, cacheDir string) {
				t.Helper()

				corrupted := 0

				require.NoError(t, filepath.WalkDir(cacheDir, func(path string, entry os.DirEntry, err error) error {
					if err != nil || entry.IsDir() || entry.Name() == "lock" {
						return err
					}

					corrupted++

					return os.WriteFile(path, []byte("not what was written"), 0o600)
				}))
				require.Positive(t, corrupted)
			},
			check: func(t *testing.T, state *manifestreader.StateStatus, disabled string) {
				t.Helper()

				// a file the relay did not write is refused: the relay runs without a cache directory and says why
				assert.NotEqual(t, manifestreader.RestoreRestored, state.Restore)
				assert.NotEmpty(t, disabled)
				assert.Equal(t, disabled, state.DisabledReason)
			},
		},
		{
			name: "the directory is read-only",
			damage: func(t *testing.T, cacheDir string) {
				t.Helper()

				require.NoError(t, os.Chmod(cacheDir, 0o500))
				t.Cleanup(func() { _ = os.Chmod(cacheDir, 0o700) })
			},
			check: func(t *testing.T, state *manifestreader.StateStatus, _ string) {
				t.Helper()

				// the restore reads, the write is refused and counted; an administrator ignores the mode
				if os.Geteuid() == 0 {
					return
				}

				assert.Equal(t, manifestreader.RestoreRestored, state.Restore)
				assert.Positive(t, state.SaveErrors)
				assert.NotEmpty(t, state.LastSaveError)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cacheDir := filepath.Join(t.TempDir(), "cache")
			data := newDirectDir(t, cacheDir)

			first := startDirect(t, data.doc(), data.opts, &directStore{})
			first.awaitGeneration(t, 1)

			if tt.wipe != nil {
				tt.wipe(t, cacheDir)
			}

			data.put("flags/a.yaml", flagsYAML(3))
			first.poll(t)
			first.awaitGeneration(t, 2)

			got, _ := first.value("key-one")
			assert.EqualValues(t, 3, got, "a wiped directory does not change what is served")

			stop(t, first)

			if tt.damage != nil {
				tt.damage(t, cacheDir)
			}

			// the store is reachable: the second run serves its content, whatever the directory holds
			data.put("flags/a.yaml", flagsYAML(5))

			second := startDirect(t, data.doc(), data.opts, &directStore{})
			second.awaitValue(t, "key-one", 5)

			got, _ = second.value("key-one")
			assert.EqualValues(t, 5, got)

			// a change after the start is written to the directory when the relay stops
			data.put("flags/a.yaml", flagsYAML(6))
			second.poll(t)
			second.awaitValue(t, "key-one", 6)
			stop(t, second)

			if tt.check != nil {
				status := second.core.Status()
				tt.check(t, &status.Source.Reader.State, status.CacheDirDisabled)
			}
		})
	}
}
