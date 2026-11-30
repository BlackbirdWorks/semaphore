package directsource_test

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/directsource"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

func TestSource_Get_Discovery(t *testing.T) {
	t.Parallel()

	tests := []struct {
		files           map[string]string
		name            string
		prefix          string
		wantInvalid     string
		wantFlagSets    int
		wantFlags       int
		wantInvalidSize int
	}{
		{
			name: "one flag set file", prefix: setsPrefix,
			files:        map[string]string{setOneKey: setA, fileA: flagFile(1)},
			wantFlagSets: 1, wantFlags: 1,
		},
		{
			name: "recursive below the prefix", prefix: setsPrefix,
			files: map[string]string{
				"flagsets/team/x/one.yaml": setA,
				"flagsets/two.json":        `{"apiKeys":["key-b"],"flags":[{"key":"flags/b.yaml"}]}`,
				fileA:                      flagFile(1),
				fileB:                      flagFile(2),
			},
			wantFlagSets: 2, wantFlags: 2,
		},
		{
			name: "no prefix reads the whole store", prefix: "",
			files:        map[string]string{"one.yaml": setA, "flags/a.yaml.bak": "x", fileA: flagFile(1)},
			wantFlagSets: 1, wantFlags: 1, wantInvalidSize: 1, wantInvalid: fileA,
		},
		{
			name: "other objects are ignored", prefix: setsPrefix,
			files: map[string]string{
				setOneKey:               setA,
				"flagsets/README.md":    "text",
				"flagsets/.hidden.yaml": "x",
				"flagsets/dir/":         "",
				fileA:                   flagFile(1),
			},
			wantFlagSets: 1, wantFlags: 1,
		},
		{
			name: "an empty store has no flag set", prefix: setsPrefix, files: map[string]string{},
		},
		{
			name: "a flag set file can name its flag files by prefix", prefix: setsPrefix,
			files: map[string]string{
				setOneKey: "apiKeys: [k]\nflags:\n  - {prefix: flags/team/}\n",
				"flags/team/a.yaml": flagFile(
					1,
				),
				"flags/team/b.yml":    "g:\n  variations: {v: 2}\n  defaultRule: {variation: v}\n",
				"flags/team/skip.txt": "no",
			},
			wantFlagSets: 1, wantFlags: 2,
		},
		{
			name: "an unknown connection is refused", prefix: setsPrefix,
			files: map[string]string{
				setOneKey: "apiKeys: [k]\nflags:\n  - {connection: elsewhere, key: x.yaml}\n",
			},
			wantInvalidSize: 1, wantInvalid: "elsewhere",
		},
		{
			name: "a flag file that does not exist yet", prefix: setsPrefix,
			files:           map[string]string{setOneKey: setA},
			wantInvalidSize: 1, wantInvalid: "does not exist",
		},
		{
			name: "an invalid flag file", prefix: setsPrefix,
			files:           map[string]string{setOneKey: setA, fileA: "f: [broken"},
			wantInvalidSize: 1, wantInvalid: "flags",
		},
		{
			name: "an unknown field", prefix: setsPrefix,
			files:           map[string]string{setOneKey: "apikeys: [k]\n"},
			wantInvalidSize: 1, wantInvalid: "not a flag set file",
		},
		{
			name: "a name that is not valid", prefix: setsPrefix,
			files:           map[string]string{"flagsets/Team_A.yaml": setA, fileA: flagFile(1)},
			wantInvalidSize: 1, wantInvalid: "does not match",
		},
		{
			name: "the same name twice", prefix: setsPrefix,
			files: map[string]string{
				"flagsets/a/one.yaml": "name: shared\n" + setA, "flagsets/b/two.yaml": "name: shared\n" + setB,
				fileA: flagFile(1), fileB: flagFile(2),
			},
			wantFlagSets: 0, wantFlags: 0, wantInvalidSize: 2, wantInvalid: "none of them held it before",
		},
		{
			name: "the same API key twice", prefix: setsPrefix,
			files: map[string]string{
				setOneKey: setA, "flagsets/two.yaml": "apiKeys: [key-a]\nflags:\n  - {key: flags/b.yaml}\n",
				fileA: flagFile(1), fileB: flagFile(2),
			},
			wantFlagSets: 0, wantFlags: 0, wantInvalidSize: 2, wantInvalid: "none of them held it before",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(tt.files)
			src := newSource(
				t,
				map[string]*memStore{connSrc: store},
				directsource.SourceSpec{Connection: connSrc, Prefix: tt.prefix},
			)

			obj, err := round(src, "")
			require.NoError(t, err)

			manifest := decode(t, obj)
			assert.Equal(t, directsource.Channel, manifest.Channel)
			assert.EqualValues(t, 1, manifest.Generation)

			status := src.Status()
			assert.Equal(t, tt.wantFlagSets, status.FlagSets)
			assert.Equal(t, tt.wantFlags, status.Flags)
			require.Len(t, status.Invalid, tt.wantInvalidSize)

			if tt.wantInvalidSize > 0 {
				assert.Contains(t, status.Invalid[0].Reason+status.Invalid[0].File, tt.wantInvalid)
			}
		})
	}
}

func TestSource_Get_Generations(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{setOneKey: setA, fileA: flagFile(1)})
	src := newSource(
		t,
		map[string]*memStore{connSrc: store},
		directsource.SourceSpec{Connection: connSrc, Prefix: setsPrefix},
	)

	first, err := round(src, "")
	require.NoError(t, err)
	assert.EqualValues(t, 1, decode(t, first).Generation)

	// nothing changed: the reader holds the content, and the generation stays
	_, err = round(src, first.ETag)
	require.ErrorIs(t, err, manifestreader.ErrNotModified)
	assert.EqualValues(t, 1, src.Status().Generation)

	// a changed flag file is a new generation
	store.put(fileA, flagFile(2))

	second, err := round(src, first.ETag)
	require.NoError(t, err)
	assert.EqualValues(t, 2, decode(t, second).Generation)
	assert.NotEqual(t, first.ETag, second.ETag)

	// a file that breaks keeps the last good version and does not move the generation
	store.put(setOneKey, "apiKeys: [key-a\n")

	_, err = round(src, second.ETag)
	require.ErrorIs(t, err, manifestreader.ErrNotModified)

	status := src.Status()
	require.Len(t, status.Invalid, 1)
	assert.True(t, status.Invalid[0].KeptPrevious)
	assert.Equal(t, 1, status.FlagSets)

	// the fix recovers
	store.put(setOneKey, setA)

	_, err = round(src, second.ETag)
	require.ErrorIs(t, err, manifestreader.ErrNotModified)
	assert.Empty(t, src.Status().Invalid)

	// removing the file removes the flag set
	store.remove(setOneKey)

	third, err := round(src, second.ETag)
	require.NoError(t, err)
	assert.EqualValues(t, 3, decode(t, third).Generation)
	assert.Zero(t, src.Status().FlagSets)
}

func TestSource_Get_StoreFailure(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		list bool
		get  bool
	}{
		{name: "the list fails", list: true},
		{name: "a read fails", get: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(map[string]string{setOneKey: setA, fileA: flagFile(1)})
			src := newSource(
				t,
				map[string]*memStore{connSrc: store},
				directsource.SourceSpec{Connection: connSrc, Prefix: setsPrefix},
			)

			// no content yet: a retryable failure, so the reader backs off
			store.down(tt.list, tt.get)

			_, err := round(src, "")
			fetch := &manifestreader.FetchError{}
			require.ErrorAs(t, err, &fetch)
			assert.True(t, fetch.Retryable)

			store.down(false, false)

			first, err := round(src, "")
			require.NoError(t, err)

			// with a held generation the previous one stays and the reader is not told to back off
			store.put(fileA, flagFile(5))
			store.down(tt.list, tt.get)

			_, err = round(src, first.ETag)
			require.ErrorIs(t, err, manifestreader.ErrNotModified)

			status := src.Status()
			assert.NotEmpty(t, status.LastError)
			assert.EqualValues(t, 2, status.Failures)
			assert.EqualValues(t, 1, status.Generation)

			store.down(false, false)

			second, err := round(src, first.ETag)
			require.NoError(t, err)
			assert.EqualValues(t, 2, decode(t, second).Generation)
			assert.Empty(t, src.Status().LastError)
		})
	}
}

// restoredOf is what a cache directory would give back after a round that produced obj: the manifest and its objects.
func restoredOf(
	t *testing.T,
	src *directsource.Source,
	store *memStore,
	obj manifestreader.Object,
) *directsource.Restored {
	t.Helper()

	restored := &directsource.Restored{ETag: obj.ETag, Manifest: obj.Bytes}

	manifest := decode(t, obj)

	for i := range manifest.Objects {
		entry := &manifest.Objects[i]

		var (
			got manifestreader.Object
			err error
		)

		req := manifestreader.GetRequest{Key: entry.Key, Limit: entry.Size}
		if entry.Connection == directsource.VirtualConnection {
			got, err = src.Get(t.Context(), req)
		} else {
			got, err = src.Wrap(entry.Connection, store).Get(t.Context(), req)
		}

		require.NoError(t, err)

		restored.Objects = append(restored.Objects, got.Bytes)
	}

	return restored
}

func TestSource_Seed(t *testing.T) {
	t.Parallel()

	files := map[string]string{setOneKey: setA, fileA: flagFile(1)}
	spec := directsource.SourceSpec{Connection: connSrc, Prefix: setsPrefix}

	coldStore := newMemStore(files)
	cold := newSource(t, map[string]*memStore{connSrc: coldStore}, spec)

	held, err := round(cold, "")
	require.NoError(t, err)

	restored := restoredOf(t, cold, coldStore, held)

	// a restart: the restored generation is kept for the same content, and exceeded for changed content
	same := newSource(t, map[string]*memStore{connSrc: newMemStore(files)}, spec)
	same.Seed(restored)

	_, err = round(same, held.ETag)
	require.ErrorIs(t, err, manifestreader.ErrNotModified)
	assert.EqualValues(t, 1, same.Status().Generation)

	changed := newSource(t, map[string]*memStore{connSrc: newMemStore(map[string]string{
		setOneKey: setA, fileA: flagFile(2),
	})}, spec)
	changed.Seed(restored)

	next, err := round(changed, held.ETag)
	require.NoError(t, err)
	assert.EqualValues(t, 2, decode(t, next).Generation)
}

func TestSource_SetSpec(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{
		setOneKey: setA, "other/two.yaml": setB, fileA: flagFile(1), fileB: flagFile(2),
	})
	src := newSource(
		t,
		map[string]*memStore{connSrc: store},
		directsource.SourceSpec{Connection: connSrc, Prefix: setsPrefix},
	)

	first, err := round(src, "")
	require.NoError(t, err)
	assert.Equal(t, 1, src.Status().FlagSets)

	tests := []struct {
		wantErr error
		name    string
		spec    directsource.Spec
	}{
		{
			name: "an unknown connection", wantErr: directsource.ErrUnknownConnection,
			spec: directsource.Spec{Sources: []directsource.SourceSpec{{Connection: "nope"}}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.ErrorIs(t, src.SetSpec(&tt.spec), tt.wantErr)
		})
	}

	// a source added without a restart is read at the next round, and the old one stays
	require.NoError(t, src.SetSpec(&directsource.Spec{Sources: []directsource.SourceSpec{
		{Connection: connSrc, Prefix: setsPrefix}, {Connection: connSrc, Prefix: "other"},
	}}))

	next, err := round(src, first.ETag)
	require.NoError(t, err)
	assert.Equal(t, 2, src.Status().FlagSets)
	assert.EqualValues(t, 2, decode(t, next).Generation)
}

func TestNew_NoLister(t *testing.T) {
	t.Parallel()

	store := newMemStore(nil)
	_, err := directsource.New(&directsource.Config{
		Backends: map[string]directsource.Backend{"web": {Store: store}},
		Spec:     directsource.Spec{Sources: []directsource.SourceSpec{{Connection: "web"}}},
	})
	require.ErrorIs(t, err, directsource.ErrNoLister)
}

// What the reader asks of the store of a connection is answered from what the round read: each object is read once.
func TestSource_Wrap(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{setOneKey: setA, fileA: flagFile(1), "extra": "x"})
	src := newSource(
		t,
		map[string]*memStore{connSrc: store},
		directsource.SourceSpec{Connection: connSrc, Prefix: setsPrefix},
	)

	obj, err := round(src, "")
	require.NoError(t, err)

	wrapped := src.Wrap("src", store)
	gets := store.gets.Load()

	for _, entry := range decode(t, obj).Objects {
		var got manifestreader.Object

		switch entry.Connection {
		case "src":
			got, err = wrapped.Get(t.Context(), manifestreader.GetRequest{Key: entry.Key, Limit: entry.Size})
		default:
			got, err = src.Get(t.Context(), manifestreader.GetRequest{Key: entry.Key, Limit: entry.Size})
		}

		require.NoError(t, err)
		require.NoError(t, controlplane.VerifyChecksum(got.Bytes, entry.Checksum))
	}

	assert.Equal(t, gets, store.gets.Load(), "the reader's reads cost no request")

	// a key the round did not read goes to the store
	got, err := wrapped.Get(t.Context(), manifestreader.GetRequest{Key: "extra", Limit: 10})
	require.NoError(t, err)
	assert.Equal(t, "x", string(got.Bytes))
}

// An unchanged round costs one list and one conditional read of each flag file, and no read of a flag set file.
func TestSource_Get_Requests(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{
		setOneKey: setA, "flagsets/two.yaml": setB, fileA: flagFile(1), fileB: flagFile(2),
	})
	src := newSource(
		t,
		map[string]*memStore{connSrc: store},
		directsource.SourceSpec{Connection: connSrc, Prefix: setsPrefix},
	)

	first, err := round(src, "")
	require.NoError(t, err)
	assert.EqualValues(t, 1, store.lists.Load())
	assert.EqualValues(t, 4, store.gets.Load(), "every object once")

	_, err = round(src, first.ETag)
	require.ErrorIs(t, err, manifestreader.ErrNotModified)
	assert.EqualValues(t, 2, store.lists.Load(), "one list a round")
	assert.EqualValues(t, 6, store.gets.Load(), "two flag files, both conditional")
	assert.EqualValues(t, 2, store.notModified.Load())

	// one changed flag set file is one read
	store.put(setOneKey, "apiKeys: [key-c]\nflags:\n  - {key: flags/a.yaml}\n")

	_, err = round(src, first.ETag)
	require.NoError(t, err)
	assert.EqualValues(t, 9, store.gets.Load(), "the changed file and the two flag files")
}

// What a hostile or careless bucket can do: too many keys, a huge object, names that differ by case, objects that
// are not YAML, a read that is denied.
func TestSource_Get_Hostile(t *testing.T) {
	t.Parallel()

	many := map[string]string{fileA: flagFile(1)}
	for i := range 10_000 {
		many[fmt.Sprintf("flagsets/set-%05d.yaml", i)] = fmt.Sprintf(
			"apiKeys: [key-%d]\nflags:\n  - {key: flags/a.yaml}\n",
			i,
		)
	}

	tests := []struct {
		files        map[string]string
		name         string
		wantErr      string
		wantFlagSets int
		wantInvalid  int
		maxObjects   int
	}{
		{name: "ten thousand flag set files", files: many, wantFlagSets: 10_000},
		{
			name: "more keys under the prefix than the limit allows", files: many, maxObjects: 100,
			wantErr: "too many keys",
		},
		{
			name: "more objects than the limit allows", maxObjects: 2,
			files: map[string]string{
				fileA: flagFile(
					1,
				),
				"flagsets/a.yaml": setA,
				"flagsets/b.yaml": "apiKeys: [k]\nflags:\n  - {key: flags/a.yaml}\n",
			},
			wantErr: "pass the limit",
		},
		{
			name: "names that differ only by case", files: map[string]string{
				"flagsets/team.yaml": setA, "flagsets/Team.yaml": setB, fileA: flagFile(1), fileB: flagFile(2),
			},
			wantFlagSets: 1, wantInvalid: 1,
		},
		{
			name: "objects that are not YAML",
			files: map[string]string{
				"flagsets/image.png": "\x89PNG",
				okKey:                setA,
				fileA:                flagFile(1),
			},
			wantFlagSets: 1,
		},
		{
			name: "a binary object with a YAML name",
			files: map[string]string{
				"flagsets/blob.yaml": "\x00\x01\x02\xff",
				okKey:                setA,
				fileA:                flagFile(1),
			},
			wantFlagSets: 1,
			wantInvalid:  1,
		},
		{
			name: "a flag file with more flags than it should be trusted with is still checked", wantFlagSets: 0,
			files:       map[string]string{okKey: setA, fileA: "f:\n  variations: {}\n"},
			wantInvalid: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(tt.files)
			backends := map[string]directsource.Backend{connSrc: {Store: store, Lister: store}}

			src, err := directsource.New(&directsource.Config{
				Backends: backends, MaxObjects: tt.maxObjects,
				Spec: directsource.Spec{Sources: []directsource.SourceSpec{{Connection: connSrc, Prefix: setsPrefix}}},
			})
			require.NoError(t, err)

			_, err = round(src, "")
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)

			status := src.Status()
			assert.Equal(t, tt.wantFlagSets, status.FlagSets)
			assert.Len(t, status.Invalid, tt.wantInvalid)
		})
	}
}

// One object that is denied fails the round, and the previous generation stays.
func TestSource_Get_ObjectLimit(t *testing.T) {
	t.Parallel()

	store := newMemStore(
		map[string]string{setOneKey: setA, fileA: strings.Repeat("# "+strings.Repeat("x", 80)+"\n", 20) + flagFile(1)},
	)
	backends := map[string]directsource.Backend{connSrc: {Store: store, Lister: store}}

	src, err := directsource.New(&directsource.Config{
		Backends: backends, MaxObjectBytes: 100,
		Spec: directsource.Spec{Sources: []directsource.SourceSpec{{Connection: connSrc, Prefix: setsPrefix}}},
	})
	require.NoError(t, err)

	_, err = round(src, "")
	require.NoError(t, err)

	status := src.Status()
	require.Len(t, status.Invalid, 1)
	assert.Contains(t, status.Invalid[0].Reason, "over 100 bytes")
}

// flipStore answers the second read of every object with other bytes, as a file that is still being written does.
type flipStore struct {
	*memStore

	reads map[string]int
}

func (f *flipStore) Get(ctx context.Context, req manifestreader.GetRequest) (manifestreader.Object, error) {
	obj, err := f.memStore.Get(ctx, req)
	if err != nil {
		return obj, err
	}

	f.mu.Lock()
	f.reads[req.Key]++
	count := f.reads[req.Key]
	f.mu.Unlock()

	if count%2 == 0 {
		obj.Bytes = append(obj.Bytes, '#')
	}

	return obj, nil
}

// An object that changes between its two reads is not taken, and the flag sets that need it are not served.
func TestSource_Get_ReadTwice(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		readTwice    bool
		wantFlagSets int
		wantInvalid  int
	}{
		{name: "a stable read", readTwice: false, wantFlagSets: 1},
		{name: "an object that changes while it is read", readTwice: true, wantInvalid: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &flipStore{
				memStore: newMemStore(map[string]string{setOneKey: setA, fileA: flagFile(1)}), reads: map[string]int{},
			}
			src, err := directsource.New(&directsource.Config{
				Backends: map[string]directsource.Backend{
					connSrc: {Store: store, Lister: store.memStore, ReadTwice: tt.readTwice},
				},
				Spec: directsource.Spec{Sources: []directsource.SourceSpec{{Connection: connSrc, Prefix: setsPrefix}}},
			})
			require.NoError(t, err)

			_, err = round(src, "")
			require.NoError(t, err)

			status := src.Status()
			assert.Equal(t, tt.wantFlagSets, status.FlagSets)
			assert.Len(t, status.Invalid, tt.wantInvalid)
		})
	}
}

// The entries of a flag set file are checked one by one, and a bad one is a problem of that file only.
func TestSource_Get_Entries(t *testing.T) {
	t.Parallel()

	toml := "[f]\n[f.variations]\nv = 1\n[f.defaultRule]\nvariation = \"v\"\n"
	segments := "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - {name: eu, members: [a]}\n"

	tests := []struct {
		files       map[string]string
		name        string
		wantInvalid string
		wantFlags   int
	}{
		{
			name: "a toml flag file, and a segments file",
			files: map[string]string{
				setOneKey:          "apiKeys: [k]\nflags:\n  - {key: flags/t.toml}\nsegments:\n  - {key: segments/eu.yaml}\n",
				"flags/t.toml":     toml,
				"segments/eu.yaml": segments,
			},
		},
		{
			name:        "a key and a prefix together",
			files:       map[string]string{setOneKey: "apiKeys: [k]\nflags:\n  - {key: a.yaml, prefix: flags/}\n"},
			wantInvalid: "exactly one of key and prefix",
		},
		{
			name:        "an entry with neither",
			files:       map[string]string{setOneKey: "apiKeys: [k]\nflags:\n  - {}\n"},
			wantInvalid: "exactly one of key and prefix",
		},
		{
			name:        "a key that starts with a slash",
			files:       map[string]string{setOneKey: "apiKeys: [k]\nflags:\n  - {key: /flags/a.yaml}\n"},
			wantInvalid: "slash",
		},
		{
			name:        "a key with an extension that is not read",
			files:       map[string]string{setOneKey: "apiKeys: [k]\nflags:\n  - {key: flags/a.txt}\n"},
			wantInvalid: "extension",
		},
		{
			name: "an empty flag file",
			files: map[string]string{
				setOneKey:      "apiKeys: [k]\nflags:\n  - {key: flags/a.toml}\n",
				"flags/a.toml": "",
			},
			wantInvalid: "empty",
		},
		{
			name:        "two documents in one flag set file",
			files:       map[string]string{setOneKey: "apiKeys: [k]\n---\nname: other\n"},
			wantInvalid: "more than one document",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(tt.files)
			src := newSource(t, map[string]*memStore{connSrc: store}, directsource.SourceSpec{
				Connection: connSrc, Prefix: setsPrefix,
			})

			_, err := round(src, "")
			require.NoError(t, err)

			status := src.Status()

			if tt.wantInvalid == "" {
				assert.Empty(t, status.Invalid)
				assert.Equal(t, 1, status.FlagSets)

				return
			}

			require.Len(t, status.Invalid, 1)
			assert.Contains(t, status.Invalid[0].Reason, tt.wantInvalid)
		})
	}
}

// The reader asks the store of a connection for an object by key: unchanged is answered as not modified, a larger
// object than the reader accepts as too large, and an unknown key goes to the store.
func TestCached_Get(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{setOneKey: setA, fileA: flagFile(1)})
	src := newSource(t, map[string]*memStore{connSrc: store}, directsource.SourceSpec{
		Connection: connSrc, Prefix: setsPrefix,
	})

	_, err := round(src, "")
	require.NoError(t, err)

	cached := src.Wrap(connSrc, store)
	obj, err := cached.Get(t.Context(), manifestreader.GetRequest{Key: fileA, Limit: 1 << 20})
	require.NoError(t, err)

	_, err = cached.Get(t.Context(), manifestreader.GetRequest{Key: fileA, ETag: obj.ETag, Limit: 1 << 20})
	require.ErrorIs(t, err, manifestreader.ErrNotModified)

	_, err = cached.Get(t.Context(), manifestreader.GetRequest{Key: fileA, Limit: 3})
	require.ErrorIs(t, err, manifestreader.ErrTooLarge)

	_, err = cached.Get(t.Context(), manifestreader.GetRequest{Key: "missing", Limit: 3})
	require.ErrorIs(t, err, manifestreader.ErrNotFound)

	store.down(false, true)

	_, err = cached.Get(t.Context(), manifestreader.GetRequest{Key: "missing", Limit: 3})
	require.Error(t, err)
}

// The files of one flag set file never stop the others: what it asks of the store is its own problem.
func TestSource_Get_OneFileDoesNotStopTheRound(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("k", 1100)
	tests := []struct {
		denied      map[string]bool
		name        string
		bad         string
		wantInvalid string
	}{
		{name: "a key that leaves the directory", bad: "  - {key: ../secret.yaml}\n", wantInvalid: ".. element"},
		{name: "a key with an empty element", bad: "  - {key: flags//a.yaml}\n", wantInvalid: "empty element"},
		{name: "a key that is too long", bad: "  - {key: " + long + ".yaml}\n", wantInvalid: "1024 bytes"},
		{name: "a prefix with a dot element", bad: "  - {prefix: flags/../x}\n", wantInvalid: ".. element"},
		{name: "a key the store refuses", bad: "  - {key: flags/denied.yaml}\n", wantInvalid: "refuses",
			denied: map[string]bool{"flags/denied.yaml": true}},
		{name: "a key that is not there", bad: "  - {key: flags/none.yaml}\n", wantInvalid: "does not exist"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(map[string]string{
				setsPrefix + "good.yaml": setA, setsPrefix + "bad.yaml": "apiKeys: [bad-key]\nflags:\n" + tt.bad,
				fileA: flagFile(1), "flags/denied.yaml": flagFile(2),
			})
			store.denied = tt.denied

			src := newSource(t, map[string]*memStore{connSrc: store}, directsource.SourceSpec{
				Connection: connSrc, Prefix: setsPrefix,
			})

			_, err := round(src, "")
			require.NoError(t, err)

			status := src.Status()
			assert.Equal(t, 1, status.FlagSets, "the good flag set is served")
			require.Len(t, status.Invalid, 1)
			assert.Contains(t, status.Invalid[0].File, "bad.yaml")
			assert.Contains(t, status.Invalid[0].Reason, tt.wantInvalid)
		})
	}
}

// What a flag set file asks for is bounded before it is read.
func TestSource_Get_LimitsBeforeReading(t *testing.T) {
	t.Parallel()

	var many strings.Builder

	many.WriteString("apiKeys: [k]\nflags:\n")

	for i := range 1500 {
		fmt.Fprintf(&many, "  - {key: flags/f%d.yaml}\n", i)
	}

	manyEntries := many.String()

	t.Run("a flag set file that lists more than 1000 files reads none of them", func(t *testing.T) {
		t.Parallel()

		store := newMemStore(
			map[string]string{setsPrefix + "big.yaml": manyEntries, setsPrefix + "ok.yaml": setA, fileA: flagFile(1)},
		)
		src := newSource(
			t,
			map[string]*memStore{connSrc: store},
			directsource.SourceSpec{Connection: connSrc, Prefix: setsPrefix},
		)

		_, err := round(src, "")
		require.NoError(t, err)

		assert.EqualValues(t, 3, store.gets.Load(), "two flag set files and one flag file")
		assert.Equal(t, 1, src.Status().FlagSets)
		require.Len(t, src.Status().Invalid, 1)
		assert.Contains(t, src.Status().Invalid[0].Reason, "more than 1000")
	})

	t.Run("a flag set file over its size limit is not read", func(t *testing.T) {
		t.Parallel()

		store := newMemStore(map[string]string{
			setsPrefix + "big.yaml": "apiKeys: [k]\n# " + strings.Repeat(
				"x",
				300,
			) + "\n",
			setsPrefix + "ok.yaml": setA,
			fileA:                  flagFile(1),
		})
		backends := map[string]directsource.Backend{connSrc: {Store: store, Lister: store}}

		src, err := directsource.New(&directsource.Config{
			Backends: backends, MaxSetFileBytes: 200,
			Spec: directsource.Spec{Sources: []directsource.SourceSpec{{Connection: connSrc, Prefix: setsPrefix}}},
		})
		require.NoError(t, err)

		_, err = round(src, "")
		require.NoError(t, err)

		assert.EqualValues(t, 2, store.gets.Load(), "the big file is refused from the listing")
		require.Len(t, src.Status().Invalid, 1)
		assert.Contains(t, src.Status().Invalid[0].Reason, "over 200 bytes")
	})

	t.Run("the objects of a round stop at the limit, and the next round does not read them again", func(t *testing.T) {
		t.Parallel()

		files := map[string]string{setsPrefix + "one.yaml": "apiKeys: [k]\nflags:\n  - {prefix: flags/}\n"}
		for i := range 400 {
			files[fmt.Sprintf("flags/f%03d.yaml", i)] = flagFile(i)
		}

		store := newMemStore(files)
		backends := map[string]directsource.Backend{connSrc: {Store: store, Lister: store}}

		src, err := directsource.New(&directsource.Config{
			Backends: backends, MaxObjects: 100, Concurrency: 1,
			Spec: directsource.Spec{Sources: []directsource.SourceSpec{{Connection: connSrc, Prefix: setsPrefix}}},
		})
		require.NoError(t, err)

		_, err = round(src, "")
		require.Error(t, err)
		assert.Less(t, store.gets.Load(), int64(150), "the round stopped after the limit")

		first := store.gets.Load()

		_, err = round(src, "")
		require.Error(t, err)
		assert.Less(t, store.gets.Load()-first, int64(60), "what was read is kept")
	})

	t.Run("a prefix of a flag set file costs no read of the files that did not change", func(t *testing.T) {
		t.Parallel()

		files := map[string]string{
			setsPrefix + "one.yaml": "apiKeys: [k]\nflags:\n  - {prefix: flags}\n",
			"flags-team-b/x.yaml":   flagFile(9),
		}
		for i := range 20 {
			files[fmt.Sprintf("flags/f%02d.yaml", i)] = fmt.Sprintf(
				"f%d:\n  variations: {v: 1}\n  defaultRule: {variation: v}\n",
				i,
			)
		}

		store := newMemStore(files)
		src := newSource(
			t,
			map[string]*memStore{connSrc: store},
			directsource.SourceSpec{Connection: connSrc, Prefix: setsPrefix},
		)

		first, err := round(src, "")
		require.NoError(t, err)
		assert.Equal(t, 20, src.Status().Flags, "flags-team-b is not below the prefix flags")

		gets := store.gets.Load()

		_, err = round(src, first.ETag)
		require.ErrorIs(t, err, manifestreader.ErrNotModified)
		assert.Equal(t, gets, store.gets.Load(), "no read at all in a round with no change")
	})
}

// A name, an API key or a public flag key that two files claim stays with the file that held it, and with nobody when
// no file did: whoever can write a file cannot take a name by the order of the keys of the objects.
func TestSource_Get_Claims(t *testing.T) {
	t.Parallel()

	prod := "name: prod\napiKeys: [real-key]\nflags:\n  - {key: flags/a.yaml}\n"
	evil := "name: prod\napiKeys: [real-key]\nflags:\n  - {key: flags/b.yaml}\n"
	pubOne := "flags:\n  - {key: flags/a.yaml}\n"
	pubTwo := "flags:\n  - {key: flags/b.yaml}\n"
	spec := directsource.SourceSpec{Connection: connSrc, Prefix: setsPrefix}

	tests := []struct {
		name string
		// first is the store of the run that served; second adds the contested file
		first, extra map[string]string
		wantServed   string
		wantReason   string
	}{
		{
			name:  "a name and a key claimed after a restart",
			first: map[string]string{setsPrefix + "prod.yaml": prod},
			extra: map[string]string{
				setsPrefix + "0-evil.yaml": evil,
			},
			wantServed: "prod.yaml",
			wantReason: "already used by",
		},
		{
			name:  "a public flag key",
			first: map[string]string{setsPrefix + "one.yaml": pubOne},
			extra: map[string]string{
				setsPrefix + "a-two.yaml": pubTwo,
				"flags/b.yaml":            flagFile(2),
			},
			wantServed: "one.yaml",
			wantReason: "already used by",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			files := map[string]string{fileA: flagFile(1), fileB: flagFile(2)}
			maps.Copy(files, tt.first)

			store := newMemStore(files)
			src := newSource(t, map[string]*memStore{connSrc: store}, spec)

			held, err := round(src, "")
			require.NoError(t, err)

			restored := restoredOf(t, src, store, held)

			for key, body := range tt.extra {
				store.put(key, body)
			}

			// while it runs, the holder keeps it
			_, err = round(src, held.ETag)
			require.ErrorIs(t, err, manifestreader.ErrNotModified)
			require.Len(t, src.Status().Invalid, 1)

			// after a restart on the same store, with the state restored, the same
			restarted := newSource(t, map[string]*memStore{connSrc: store}, spec)
			restarted.Seed(restored)

			_, err = round(restarted, held.ETag)
			require.ErrorIs(t, err, manifestreader.ErrNotModified)

			status := restarted.Status()
			require.Len(t, status.Invalid, 1)
			assert.Contains(t, status.Invalid[0].Reason, tt.wantReason)
			assert.NotContains(t, status.Invalid[0].File, tt.wantServed)

			// with no state, nobody gets the contested claim
			cold := newSource(t, map[string]*memStore{connSrc: store}, spec)

			_, err = round(cold, "")
			require.NoError(t, err)
			assert.Len(t, cold.Status().Invalid, 2)
			assert.Zero(t, cold.Status().FlagSets)
		})
	}
}

// What a flag set file points at is never repeated: a flag entry can name any object the relay can read.
func TestSource_Get_NothingLeaks(t *testing.T) {
	t.Parallel()

	const secret = "hunter2-SECRET-VALUE"

	var logs syncLog

	store := newMemStore(map[string]string{
		setsPrefix + "one.yaml":   "apiKeys: [k]\nflags:\n  - {key: private/other.yaml}\n",
		setsPrefix + "two.yaml":   "apiKeys: " + secret + "\n",
		setsPrefix + "three.yaml": "apiKeys: [k3]\nflgas: " + secret + "\n",
		setsPrefix + "four.yaml":  "apiKeys: [k4]\nflags:\n  - {key: private/list.yaml}\n",
		"private/other.yaml":      secret + ": 1\n" + secret + "x:\n  variations: {" + secret + ": 1}\n",
		"private/list.yaml":       "- " + secret + "\n",
	})

	src, err := directsource.New(&directsource.Config{
		Backends: map[string]directsource.Backend{connSrc: {Store: store, Lister: store}},
		Spec:     directsource.Spec{Sources: []directsource.SourceSpec{{Connection: connSrc, Prefix: setsPrefix}}},
		Logger:   slog.New(slog.NewJSONHandler(&logs, nil)),
	})
	require.NoError(t, err)

	_, err = round(src, "")
	require.NoError(t, err)

	status := src.Status()
	require.Len(t, status.Invalid, 4)

	dump, err := json.Marshal(status)
	require.NoError(t, err)

	assert.NotContains(t, string(dump), secret)
	assert.NotContains(t, logs.String(), secret)
	assert.Contains(t, logs.String(), "not usable")
}
