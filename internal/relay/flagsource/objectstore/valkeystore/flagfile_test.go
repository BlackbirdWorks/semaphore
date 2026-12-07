package valkeystore_test

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest/keysynctest"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/valkeystore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const goffKey = "goff/flags.json"

// goffFile is the setting of the layout of GO Feature Flag under the prefix prefixGOFF.
func goffFile(prefix string) func(*valkeystore.Config) {
	return func(cfg *valkeystore.Config) {
		cfg.FlagFiles = []valkeystore.FlagFile{{Key: goffKey, Prefix: prefix}}
	}
}

const (
	flagOne = `{"variations":{"on":true,"off":false},"defaultRule":{"variation":"on"}}`
	flagTwo = `{"variations":{"a":1,"b":2},"defaultRule":{"variation":"b"}}`
)

// The keys under the prefix are the flags of one JSON object, sorted by name, each value as it is stored (white space
// aside), with the name that the key has once the prefix is cut.
func TestValkeyStore_FlagFile_Document(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		prefix string
		keys   map[string]string
		want   string
	}{
		{
			name: "two flags", prefix: prefixGOFF,
			keys: map[string]string{"goff:beta": flagTwo, "goff:alpha": flagOne, "other:x": "{}"},
			want: `{"alpha":` + flagOne + `,"beta":` + flagTwo + `}`,
		},
		{
			name: "white space in a value is dropped", prefix: "p:",
			keys: map[string]string{"p:a": " {\n \"variations\" : { \"x\" : 1 }\n}\n"},
			want: `{"a":{"variations":{"x":1}}}`,
		},
		{
			name: "no prefix takes every key", prefix: "",
			keys: map[string]string{"a": "1", "b": `"two"`, "c": "[true]"},
			want: `{"a":1,"b":"two","c":[true]}`,
		},
		{
			name: "a name with characters that JSON escapes", prefix: "p:",
			keys: map[string]string{"p:a\"b": "1", "p:ü b": "2"},
			want: `{"a\"b":1,"ü b":2}`,
		},
		{
			name: "glob characters of the prefix are literal", prefix: `*?[a]\`,
			keys: map[string]string{`*?[a]\x`: "1", "zz?[a]\\y": "2", `abc`: "3"},
			want: `{"x":1}`,
		},
		{
			name: "the prefix is cut once", prefix: "p:",
			keys: map[string]string{"p:p:a": "1"},
			want: `{"p:a":1}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)
			for key, value := range tt.keys {
				stub.Put(key, value)
			}

			store := storeOn(t, stub.Address(), nil, goffFile(tt.prefix))

			obj, err := read(t.Context(), store, goffKey, "")
			require.NoError(t, err)

			assert.Equal(t, tt.want, string(obj.Bytes))
			assert.True(t, jsontext.Value(obj.Bytes).IsValid())
			assert.Equal(t, hashHex(tt.want), obj.ETag)
		})
	}
}

// The document is the one that GO Feature Flag builds from the same keys: the same JSON object of the flags (the order
// of the fields inside a flag is the one of the stored value, GO Feature Flag sorts them).
func TestValkeyStore_FlagFile_SameAsGOFF(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("goff:alpha", flagOne)
	stub.Put("goff:beta", flagTwo)

	store := storeOn(t, stub.Address(), nil, goffFile(prefixGOFF))

	obj, err := read(t.Context(), store, goffKey, "")
	require.NoError(t, err)

	// what the retriever of GO Feature Flag does: a map of the decoded values, encoded again
	decoded := map[string]any{}

	for name, raw := range map[string]string{"alpha": flagOne, "beta": flagTwo} {
		var value any

		require.NoError(t, json.Unmarshal([]byte(raw), &value, jsonkit.Lenient()))

		decoded[name] = value
	}

	want, err := json.Marshal(decoded, jsonkit.Wire())
	require.NoError(t, err)

	assert.JSONEq(t, string(want), string(obj.Bytes))
}

// A value that is not JSON is an unreadable item, not a failed pass: the other flags are served, the broken one is
// absent at a cold start and keeps its held definition afterwards. The log holds no text of the value.
func TestValkeyStore_FlagFile_NotJSON(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("goff:alpha", flagOne)
	stub.Put("goff:broken", "{PLANTED-FLAG-CONTENT")

	store := storeOn(t, stub.Address(), nil, goffFile(prefixGOFF))
	ctx, out := keysynctest.Logged(t)

	obj, err := read(ctx, store, goffKey, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"alpha":`+flagOne+`}`, string(obj.Bytes), "a cold start serves the rest")
	assert.Equal(t, 1, out.Count("are not read"), "one warning for the state")
	assert.NotContains(t, out.Text(), "PLANTED")

	// repaired: served, and the line that says so is logged once
	stub.Put("goff:broken", flagTwo)

	obj, err = read(ctx, store, goffKey, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"alpha":`+flagOne+`,"broken":`+flagTwo+`}`, string(obj.Bytes))
	assert.Equal(t, 1, out.Count("JSON again"))

	// broken again: the definition held stays served
	stub.Put("goff:broken", "{")

	obj, err = read(ctx, store, goffKey, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"alpha":`+flagOne+`,"broken":`+flagTwo+`}`, string(obj.Bytes))
	assert.Equal(t, 2, out.Count("are not read"))
}

// No key under the prefix is the empty flag file (the newest state: no flag, as for GO Feature Flag), with an ETag of
// its own, so that the flags that were served are replaced; a key that is gone when it is read, or that holds a set,
// is left out.
func TestValkeyStore_FlagFile_Keys(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	store := storeOn(t, stub.Address(), nil, goffFile(prefixGOFF))

	empty, err := read(t.Context(), store, goffKey, "")
	require.NoError(t, err)
	assert.Equal(t, "{}", string(empty.Bytes))

	stub.Put("goff:alpha", flagOne)
	stub.Put("goff:gone", flagTwo)
	stub.FailKey("goff:gone", "$-1\r\n") // listed by SCAN, deleted before its GET
	stub.PutSet("goff:set", "member")

	obj, err := read(t.Context(), store, goffKey, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"alpha":`+flagOne+`}`, string(obj.Bytes))

	stub.Delete("goff:alpha")
	stub.FailKey("goff:gone", "")
	stub.Delete("goff:gone")

	last, err := read(t.Context(), store, goffKey, obj.ETag)
	require.NoError(t, err, "every flag deleted is a new state, not a file that is not there")
	assert.Equal(t, "{}", string(last.Bytes))
	assert.NotEqual(t, obj.ETag, last.ETag)
	assert.Equal(t, empty.ETag, last.ETag)
}

// The ETag follows the document: a changed flag, a new flag and a removed flag move it, the order of the writes and a
// rewrite with the same bytes do not.
func TestValkeyStore_FlagFile_ETag(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("goff:alpha", flagOne)
	stub.Put("goff:beta", flagTwo)

	store := storeOn(t, stub.Address(), nil, goffFile(prefixGOFF))

	first, err := read(t.Context(), store, goffKey, "")
	require.NoError(t, err)

	stub.Put("goff:alpha", flagOne)

	_, err = read(t.Context(), store, goffKey, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified, "the same bytes")

	stub.Put("goff:alpha", ` `+flagOne+"\n")

	_, err = read(t.Context(), store, goffKey, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified, "the same flag with other white space")

	stub.Put("goff:alpha", flagTwo)

	changed, err := read(t.Context(), store, goffKey, first.ETag)
	require.NoError(t, err)
	assert.NotEqual(t, first.ETag, changed.ETag)
	assert.JSONEq(t, `{"alpha":`+flagTwo+`,"beta":`+flagTwo+`}`, string(changed.Bytes))

	stub.Delete("goff:beta")

	removed, err := read(t.Context(), store, goffKey, changed.ETag)
	require.NoError(t, err)
	assert.JSONEq(t, `{"alpha":`+flagTwo+`}`, string(removed.Bytes))

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: goffKey, Limit: 5})
	require.ErrorIs(t, err, objectstore.ErrTooLarge, "a document over the limit")
}

// The flag file is listed with its marker, and it stands in front of a real key of the same name.
func TestValkeyStore_FlagFile_Listed(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("goff:alpha", flagOne)
	stub.Put(goffKey, "shadowed")
	stub.Put("goff/other.json", "{}")

	store := storeOn(t, stub.Address(), nil, goffFile(prefixGOFF))

	obj, err := read(t.Context(), store, goffKey, "")
	require.NoError(t, err)
	assert.JSONEq(t, `{"alpha":`+flagOne+`}`, string(obj.Bytes))

	page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: "goff/", Delimiter: "/"})
	require.NoError(t, err)

	want := []objectstore.ListEntry{
		{Key: goffKey, Marker: obj.ETag, Size: int64(len(obj.Bytes))},
		{Key: "goff/other.json", Marker: hashHex("{}"), Size: 2},
	}
	assert.Equal(t, want, page.Entries)

	head, err := store.Head(t.Context(), goffKey)
	require.NoError(t, err)
	assert.Equal(t, want[0], head)

	// a listing that does not cover the file, and one that has a delimiter in the way
	page, err = store.List(t.Context(), objectstore.ListRequest{Prefix: "other/"})
	require.NoError(t, err)
	assert.Empty(t, page.Entries)

	page, err = store.List(t.Context(), objectstore.ListRequest{Prefix: "goff", Delimiter: "/"})
	require.NoError(t, err)
	assert.Equal(t, []string{"goff:alpha"}, keysOf(page.Entries), "the file is below the folder goff/, the key is not")

	// no flag: the file is still listed, as the empty flag file that is the newest state
	stub.Delete("goff:alpha")

	page, err = store.List(t.Context(), objectstore.ListRequest{Prefix: "goff/"})
	require.NoError(t, err)
	assert.Equal(t, []objectstore.ListEntry{
		{Key: goffKey, Marker: hashHex("{}"), Size: 2},
		{Key: "goff/other.json", Marker: hashHex("{}"), Size: 2},
	}, page.Entries)
}

// A document that is larger than a listing can carry is listed with a size above the limit of an object, so that the
// reader reads it and gets the refusal.
func TestValkeyStore_FlagFile_ListedTooLarge(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("goff:big", `"`+strings.Repeat("x", 17<<20)+`"`)

	store := storeOn(t, stub.Address(), nil, goffFile(prefixGOFF))

	head, err := store.Head(t.Context(), goffKey)
	require.NoError(t, err)
	assert.Greater(t, head.Size, int64(16<<20))
	assert.Equal(t, "oversize", head.Marker)
}
