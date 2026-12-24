package polling_test

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

// The answer of a slow read is applied only under the flag set file it was read for: when that file changed meanwhile,
// here from API keys to public, the bytes read before the change are not sent with the new definition.
func TestSource_Run_ASlowReadIsNotAppliedToAChangedDefinition(t *testing.T) {
	t.Parallel()

	const (
		underKeys = 20
		rewritten = 30
		files     = "flags:\n  - {key: " + fileA + "}\n  - {key: " + fileB + "}\n"
		public    = "public: true\n" + files
	)

	keyed := "apiKeys: [" + testsecret.Decode("a2V5LWE=") + "]\n" + files

	tests := []struct {
		name string
		// the flag set file before and after the change
		before, after string
		wantVersions  []string
	}{
		{name: "keys removed while the read runs", before: keyed, after: public, wantVersions: []string{"30"}},
		{name: "the flag set file is unchanged", before: public, after: public, wantVersions: []string{"20", "30"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				objects := hangFiles()
				objects[setsPrefix+"ab.yaml"] = tt.before

				store := newHangStore(objects)
				run := runHangWith(t, store, time.Time{}, fastPoll, 4)

				synctest.Wait()
				require.NotNil(t, setOf(run.drain(), "ab.yaml"))

				// the read of this version outlasts the wait of its pass: the pass goes on without it
				store.slow(slowRead)
				store.put(fileB, flagFile(underKeys))
				time.Sleep(fastPoll + fastBound + time.Second)
				synctest.Wait()

				store.hang(fileB, 0, "")
				store.put(setsPrefix+"ab.yaml", tt.after)
				store.put(fileB, flagFile(rewritten))

				var seen []string

				for range 2 * int(slowRead/time.Second) {
					time.Sleep(time.Second)
					synctest.Wait()

					for _, event := range run.drain() {
						version := versionOf(&event, fileB)
						if event.Set.Key == setsPrefix+"ab.yaml" && string(event.Bytes) == tt.after &&
							version != "" && (len(seen) == 0 || seen[len(seen)-1] != version) {
							seen = append(seen, version)
						}
					}
				}

				assert.Equal(t, tt.wantVersions, seen, "the versions of b sent with the flag set file as it is now")

				run.stop(t)
			})
		})
	}
}
