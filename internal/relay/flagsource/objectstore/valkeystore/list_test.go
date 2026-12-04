package valkeystore_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialtest"
)

// The prefix of a listing is literal: the glob characters in it are escaped for MATCH, and only the keys that start
// with it are listed.
func TestValkeyStore_List_Prefix(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		prefix      string
		wantPattern string
		wantKeys    []string
	}{
		{name: "plain", prefix: "flags/", wantPattern: "flags/*", wantKeys: []string{keyFlagsA, keyFlagsB}},
		{name: "empty", prefix: "", wantPattern: "*", wantKeys: validKeys()},
		{name: "a star", prefix: "a*", wantPattern: `a\**`, wantKeys: []string{keyStar}},
		{name: "a question mark", prefix: "a?", wantPattern: `a\?*`, wantKeys: []string{keyQuery}},
		{name: "a bracket set", prefix: "a[", wantPattern: `a\[*`, wantKeys: []string{keyBracket}},
		{name: "a closing bracket", prefix: "a[bc]", wantPattern: `a\[bc\]*`, wantKeys: []string{keyBracket}},
		{
			name:        "every meta character but the backslash",
			prefix:      `*?[]`,
			wantPattern: `\*\?\[\]*`,
			wantKeys:    []string{keyMeta},
		},
		{
			name:        "a caret and a dash are no meta character here",
			prefix:      "^-",
			wantPattern: "^-*",
			wantKeys:    []string{keyCaret},
		},
		{
			name:        "a space and a multibyte letter",
			prefix:      "ü a/",
			wantPattern: "ü a/*",
			wantKeys:    []string{keyUml},
		},
		{name: "no key", prefix: "nothing/", wantPattern: "nothing/*"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			stub := dialtest.StartStub(t, nil, nil)

			for _, key := range allKeys() {
				stub.Put(key, "x: 1\n")
			}

			store := storeOn(t, stub.Address(), nil, nil)

			page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: tt.prefix})
			require.NoError(t, err)

			assert.Equal(t, tt.wantKeys, keysOf(page.Entries))
			assert.Equal(
				t,
				[][]string{{"scan", "0", "MATCH", tt.wantPattern, "COUNT", "1000"}},
				lower(dataCommandsOf(stub, "SCAN")),
			)
		})
	}
}

func allKeys() []string {
	return []string{
		keyCaret, keyStar, keyQuery, keyBracket, keyMeta, keyFlagsA, keyFlagsB, keyUml,
	}
}

// validKeys are the keys of allKeys that a Get can read: a backslash is in no clean key.
func validKeys() []string {
	return []string{
		keyMeta, keyCaret, keyStar, keyQuery, keyBracket, keyFlagsA, keyFlagsB, keyUml,
	}
}

func keysOf(entries []objectstore.ListEntry) []string {
	keys := make([]string, 0, len(entries))

	for _, entry := range entries {
		keys = append(keys, entry.Key)
	}

	if len(keys) > 0 {
		return sorted(keys)
	}

	return nil
}

// dataCommandsOf are the commands of one name that the server saw.
func dataCommandsOf(stub *dialtest.Stub, name string) [][]string {
	var out [][]string

	for _, args := range dataCommands(stub) {
		if strings.EqualFold(args[0], name) {
			out = append(out, args)
		}
	}

	return out
}

// A cursor that does not end in one round trip is followed to its end, and the keys are every key once.
func TestValkeyStore_List_Cursor(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)

	want := make([]string, 0, 2500)

	for i := range 2500 {
		key := prefixSets + pad(i) + ".yaml"

		want = append(want, key)
		stub.Put(key, "x: 1\n")
	}

	store := storeOn(t, stub.Address(), nil, nil)

	page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets, Limit: 5000})
	require.NoError(t, err)

	assert.Equal(t, sorted(want[:objectstore.MaxPage]), keysOf(page.Entries), "a page is at most the bound")
	assert.NotEmpty(t, page.Next)
	assert.Len(
		t,
		lower(dataCommandsOf(stub, "SCAN")),
		3,
		"COUNT 1000 over 2500 keys: three rounds, then the cursor is 0",
	)
}

// A server whose cursor never ends is a failed listing, not a loop.
func TestValkeyStore_List_CursorLoop(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.FailCommand("SCAN", "*2\r\n$1\r\n7\r\n*0\r\n")

	store := storeOn(t, stub.Address(), nil, nil)

	_, err := store.List(t.Context(), objectstore.ListRequest{})

	fetch, ok := errorAs(err)
	require.True(t, ok)
	assert.Equal(t, objectstore.ReasonError, fetch.Reason)
	require.ErrorIs(t, err, errListLoop())

	// the guard stops at the first repeated cursor: two SCAN, not a million
	scans := 0

	for _, args := range lower(stub.Commands()) {
		if args[0] == "scan" {
			scans++
		}
	}

	assert.Equal(t, 2, scans)
}

// A key that is no object (a set, a name a Get would refuse) is not listed, and a key that is gone when its value is
// read is skipped.
func TestValkeyStore_List_Skips(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("sets/a.yaml", "x: 1\n")
	stub.Put("sets/gone.yaml", "x: 2\n")
	stub.Put("sets/\x01bad.yaml", "x: 3\n")
	stub.Put("sets/trailing.", "x: 4\n")
	stub.PutSet("sets/set.yaml", "member")
	stub.FailKey("sets/gone.yaml", "$-1\r\n")

	store := storeOn(t, stub.Address(), nil, nil)

	page, err := store.List(t.Context(), objectstore.ListRequest{Prefix: prefixSets})
	require.NoError(t, err)

	assert.Equal(t, []string{"sets/a.yaml"}, keysOf(page.Entries))
}

// The listing of one key by its name, as the reader asks for it, finds the key and not a longer name.
func TestValkeyStore_List_Refuses(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	store := storeOn(t, stub.Address(), nil, nil)

	tests := []struct {
		name string
		req  objectstore.ListRequest
	}{
		{name: "a prefix with a control character", req: objectstore.ListRequest{Prefix: "a\nb"}},
		{name: "a prefix that is absolute", req: objectstore.ListRequest{Prefix: "/a"}},
		{name: "another delimiter", req: objectstore.ListRequest{Delimiter: ":"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := store.List(t.Context(), tt.req)

			fetch, ok := errorAs(err)
			require.True(t, ok)
			assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
		})
	}

	t.Cleanup(func() { assert.Empty(t, dataCommands(stub)) }) // after the parallel rows ran: no command for a refusal
}

func TestValkeyStore_Head(t *testing.T) {
	t.Parallel()

	stub := dialtest.StartStub(t, nil, nil)
	stub.Put("sets/a.yaml", "x: 1\n")

	store := storeOn(t, stub.Address(), nil, nil)

	assert.True(t, store.CanHead())

	entry, err := store.Head(t.Context(), "sets/a.yaml")
	require.NoError(t, err)
	assert.Equal(t, objectstore.ListEntry{Key: "sets/a.yaml", Marker: hashHex("x: 1\n"), Size: 5}, entry)

	_, err = store.Head(t.Context(), "sets/none.yaml")
	require.ErrorIs(t, err, objectstore.ErrNotFound)

	_, err = store.Head(t.Context(), "../x")

	fetch, ok := errorAs(err)
	require.True(t, ok)
	assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
}
