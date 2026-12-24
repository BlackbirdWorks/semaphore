package polling_test

import (
	"path"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

// The answer of a slow read that started for a flag set with API keys is not sent with a definition without them. Any
// other change of the flag set file keeps the answer, so a file that changes often cannot keep an object from loading.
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
		{
			name: "a public flag set file is rewritten", before: public, after: public + "# edited\n",
			wantVersions: []string{"20", "30"},
		},
		{
			name: "a keyed flag set file is rewritten", before: keyed, after: keyed + "# edited\n",
			wantVersions: []string{"20", "30"},
		},
		{name: "keys added while the read runs", before: public, after: keyed, wantVersions: []string{"20", "30"}},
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

// Bytes that were read while only flag sets with API keys named a file are not sent with a definition without them,
// although the listing says that the file did not change: the file is read again. Every other change of the flag set
// file keeps them.
func TestSource_Poll_KeyedBytesAreReadAgainForAPublicSet(t *testing.T) {
	t.Parallel()

	const (
		setKey = setsPrefix + "a.yaml"
		files  = "flags:\n  - {key: " + fileA + "}\n"
		public = "public: true\n" + files
	)

	keyed := "apiKeys: [" + testsecret.Decode("a2V5LWE=") + "]\n" + files
	refused := &objectstore.FetchError{Err: errDown, Reason: objectstore.ReasonDenied}

	tests := []struct {
		// wantErr is the error of the last pass: it fails when the connection answered no read at all
		wantErr error
		// change changes the store after the first pass
		change func(store *memStore)
		name   string
		// the flag set file of the first pass, and of the last one
		before, after string
		// wantBody is the content of the file as the last pass sends it, empty when it is not sent
		wantBody string
		wantGets int
	}{
		{name: "keys removed", before: keyed, after: public, wantBody: flagFile(1), wantGets: 2},
		{
			name: "keys removed, the file may no longer be read", before: keyed, after: public,
			change: func(store *memStore) { store.denied[fileA] = true }, wantGets: 2,
		},
		{
			name: "keys removed, the read fails", before: keyed, after: public,
			change: func(store *memStore) { store.flaky[fileA] = true }, wantGets: 2,
			wantErr: polling.ErrPass,
		},
		{
			name: "keys removed, a write that the listing does not show", before: keyed, after: public,
			change: func(store *memStore) {
				store.listedAs[fileA] = store.markerOf(fileA, store.objects[fileA])
				store.objects[fileA] = []byte(flagFile(2))
			},
			wantBody: flagFile(2), wantGets: 2,
		},
		{
			name: "keys removed, the folder of the file cannot be listed", before: keyed, after: public,
			change: func(store *memStore) {
				store.unlisted, store.failErr = path.Dir(fileA)+"/", refused
				store.denied[fileA] = true
			},
			wantGets: 2,
		},
		{name: "keys kept", before: keyed, after: keyed + "# edited\n", wantBody: flagFile(1), wantGets: 1},
		{
			name:     "a public set stays public",
			before:   public,
			after:    public + "# edited\n",
			wantBody: flagFile(1),
			wantGets: 1,
		},
		{name: "keys added", before: public, after: keyed, wantBody: flagFile(1), wantGets: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(map[string]string{setKey: tt.before, fileA: flagFile(1)})
			src := newSource(t, store, nil)

			_, err := pass(t, src)
			require.NoError(t, err)

			store.put(setKey, tt.after)

			if tt.change != nil {
				store.mu.Lock()
				tt.change(store)
				store.mu.Unlock()
			}

			events, err := pass(t, src)
			require.ErrorIs(t, err, tt.wantErr)

			event := setOf(events, "a.yaml")
			require.NotNil(t, event)
			assert.Equal(t, tt.wantBody, filesOf(event)[fileA])
			assert.Equal(t, tt.wantGets, store.getsOf(fileA))
		})
	}
}

// The bytes of a keyed flag set do not come back after passes that could list nothing, when the set is public by then.
func TestSource_Poll_KeyedBytesAfterAFailedListing(t *testing.T) {
	t.Parallel()

	const (
		setKey = setsPrefix + "a.yaml"
		files  = "flags:\n  - {key: " + fileA + "}\n"
		public = "public: true\n" + files
	)

	keyed := "apiKeys: [" + testsecret.Decode("a2V5LWE=") + "]\n" + files

	tests := []struct {
		name     string
		wantBody string
		denied   bool
	}{
		{name: "the file is read again", wantBody: flagFile(1)},
		{name: "the file may no longer be read", denied: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(map[string]string{setKey: keyed, fileA: flagFile(1)})
			src := newSource(t, store, nil)

			_, err := pass(t, src)
			require.NoError(t, err)

			store.put(setKey, public)

			store.mu.Lock()
			store.failList, store.failErr = true, errDown
			store.denied[fileA] = tt.denied
			store.mu.Unlock()

			_, err = pass(t, src)
			require.ErrorIs(t, err, polling.ErrPass)

			store.mu.Lock()
			store.failList = false
			store.mu.Unlock()

			events, err := pass(t, src)
			require.NoError(t, err)

			event := setOf(events, "a.yaml")
			require.NotNil(t, event)
			assert.Equal(t, tt.wantBody, filesOf(event)[fileA])
		})
	}
}
