package storetest

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
)

const (
	// setsPrefix is the prefix the cases list below.
	setsPrefix = "sets/"
	// The sizes of the listings of the cases: more keys than a page holds, so that a listing has several pages.
	pagesKeys, pagesLimit, wholeLimit = 23, 5, 7
	tokenKeys, tokenLimit             = 9, 4
	// getLimit is the size limit of the reads the cases make.
	getLimit = 100
	// manyKeys is one key more than a page holds: a listing with no limit has two pages, the second with one key.
	manyKeys = objectstore.MaxPage + 1
	// hugeLimit is a limit above what a page may hold.
	hugeLimit = 5 * objectstore.MaxPage
)

// ListerFixture is one store that lists, with the backend that arranges its objects.
type ListerFixture struct {
	// Store reads the objects the Lister lists: the key of an entry is the key of a Get.
	Store objectstore.ObjectStore
	// Lister is the listing under test. It may be the same value as Store.
	Lister objectstore.Lister
	// Backend puts, overwrites and deletes objects. Fail, Hang and PutVersion are not used.
	Backend Backend
	// NoModified is why the store reports no modification time, empty for a store that does. The entry case then
	// checks that the time is zero instead of set.
	NoModified string
}

// ListerFactory returns a fresh fixture whose listing is empty: no object of another case is visible.
type ListerFactory func(t *testing.T) ListerFixture

// listerCase is one row of the contract of a [objectstore.Lister].
type listerCase struct {
	run  func(t *testing.T, fix *ListerFixture)
	name string
}

// RunLister runs the contract of a [objectstore.Lister] as parallel subtests of t named after backend: the pages
// together are every key under the prefix, sorted, each page is at most the limit, a token resumes where its page
// ended, a marker moves when the object is written again and stays when it is not, a deleted object is gone from the
// next listing, a delimiter keeps a listing to one folder, the key of an entry is the key a Get takes, more keys than a
// page holds come in pages of at most the bound, a cancelled context ends a listing with an error, and a listing that
// changes between two pages repeats no key.
func RunLister(t *testing.T, backend string, factory ListerFactory) {
	t.Helper()

	t.Run(backend, func(t *testing.T) {
		for _, current := range listerCases() {
			t.Run(current.name, func(t *testing.T) {
				t.Parallel()

				fix := factory(t)

				current.run(t, &fix)
			})
		}
	})
}

func putAll(t *testing.T, fix *ListerFixture, keys ...string) {
	t.Helper()

	for _, key := range keys {
		require.NoError(t, fix.Backend.Put(key, []byte("body of "+key)))
	}
}

// pageKeys is the keys of the pages of a listing, each with its entries.
func pageKeys(entries []objectstore.ListEntry) []string {
	keys := make([]string, 0, len(entries))

	for _, entry := range entries {
		keys = append(keys, entry.Key)
	}

	return keys
}

// listEntries lists every page of a request and returns the entries; the pages are at most limit long.
func listEntries(t *testing.T, lister objectstore.Lister, req objectstore.ListRequest) []objectstore.ListEntry {
	t.Helper()

	var entries []objectstore.ListEntry

	for range 1000 {
		page, err := lister.List(t.Context(), req)
		require.NoError(t, err)

		if req.Limit > 0 {
			assert.LessOrEqual(t, len(page.Entries), req.Limit, "a page is at most the limit")
		}

		entries = append(entries, page.Entries...)

		if page.Next == "" {
			return entries
		}

		req.Token = page.Next
	}

	require.FailNow(t, "the listing does not end")

	return nil
}

func numbered(count int) []string {
	keys := make([]string, 0, count)

	for i := range count {
		keys = append(keys, fmt.Sprintf("%s%03d.yaml", setsPrefix, i))
	}

	return keys
}

func listerCases() []listerCase {
	return []listerCase{
		{name: "pages-are-every-key-under-the-prefix-sorted", run: casePages},
		{name: "a-page-is-at-most-the-limit-and-a-token-resumes", run: caseToken},
		{name: "a-missing-prefix-is-an-empty-listing", run: caseMissingPrefix},
		{name: "a-prefix-may-end-inside-a-name", run: casePartialPrefix},
		{name: "a-delimiter-keeps-the-listing-to-one-folder", run: caseDelimiter},
		{name: "the-marker-moves-with-the-object-only", run: caseMarker},
		{name: "a-deleted-object-is-gone-from-the-next-listing", run: caseVanished},
		{name: "an-entry-describes-the-object-a-get-reads", run: caseEntry},
		{name: "head-agrees-with-the-listing-when-offered", run: caseHead},
		{name: "a-get-carries-the-marker-of-its-own-bytes", run: caseGetMarker},
		{name: "more-keys-than-a-page-holds-come-in-pages-of-at-most-the-bound", run: caseManyPages},
		{name: "a-cancelled-context-ends-the-listing-with-an-error", run: caseCancelled},
		{name: "a-listing-that-changes-between-pages-repeats-no-key", run: caseChangesBetweenPages},
	}
}

func casePages(t *testing.T, fix *ListerFixture) {
	t.Helper()

	want := numbered(pagesKeys)

	putAll(t, fix, want...)
	putAll(t, fix, "other/a.yaml", "sets-not/a.yaml")

	got := listEntries(t, fix.Lister, objectstore.ListRequest{Prefix: setsPrefix, Limit: pagesLimit})

	assert.Equal(t, want, pageKeys(got))

	whole := listEntries(t, fix.Lister, objectstore.ListRequest{Limit: wholeLimit})

	assert.Equal(t, slices.Sorted(slices.Values(append(slices.Clone(want), "other/a.yaml", "sets-not/a.yaml"))),
		pageKeys(whole))
}

func caseToken(t *testing.T, fix *ListerFixture) {
	t.Helper()

	keys := numbered(tokenKeys)

	putAll(t, fix, keys...)

	first, err := fix.Lister.List(t.Context(), objectstore.ListRequest{Prefix: setsPrefix, Limit: tokenLimit})
	require.NoError(t, err)
	require.NotEmpty(t, first.Next, "more keys than a page holds")
	assert.Equal(t, keys[:tokenLimit], pageKeys(first.Entries))

	// a caller that lost the answer asks again with the same token and gets the same page
	for range 2 {
		second, again := fix.Lister.List(
			t.Context(),
			objectstore.ListRequest{Prefix: setsPrefix, Limit: tokenLimit, Token: first.Next},
		)
		require.NoError(t, again)
		assert.Equal(t, keys[tokenLimit:2*tokenLimit], pageKeys(second.Entries))
	}
}

func caseMissingPrefix(t *testing.T, fix *ListerFixture) {
	t.Helper()

	putAll(t, fix, "sets/a.yaml")

	page, err := fix.Lister.List(t.Context(), objectstore.ListRequest{Prefix: "nothing/"})
	require.NoError(t, err)
	assert.Empty(t, page.Entries)
	assert.Empty(t, page.Next)
}

func casePartialPrefix(t *testing.T, fix *ListerFixture) {
	t.Helper()

	putAll(t, fix, "sets/a.yaml", "sets/ab.yaml", "sets/b.yaml")

	got := listEntries(t, fix.Lister, objectstore.ListRequest{Prefix: "sets/a"})

	assert.Equal(t, []string{"sets/a.yaml", "sets/ab.yaml"}, pageKeys(got))
}

func caseDelimiter(t *testing.T, fix *ListerFixture) {
	t.Helper()

	putAll(t, fix, "sets/a.yaml", "sets/b.yaml", "sets/deep/c.yaml", "sets/deep/er/d.yaml")

	got := listEntries(t, fix.Lister, objectstore.ListRequest{Prefix: setsPrefix, Delimiter: "/", Limit: 1})

	assert.Equal(t, []string{"sets/a.yaml", "sets/b.yaml"}, pageKeys(got))
}

func caseMarker(t *testing.T, fix *ListerFixture) {
	t.Helper()

	putAll(t, fix, "sets/a.yaml", "sets/b.yaml")

	list := func() map[string]string {
		markers := map[string]string{}

		for _, entry := range listEntries(t, fix.Lister, objectstore.ListRequest{Prefix: setsPrefix}) {
			markers[entry.Key] = entry.Marker
		}

		return markers
	}

	before := list()

	require.NotEmpty(t, before["sets/a.yaml"])
	assert.Equal(t, before, list(), "the markers of an unchanged listing are the same")

	// the same length with other bytes: the marker still moves
	require.NoError(t, fix.Backend.Put("sets/a.yaml", []byte("BODY OF sets/a.yaml")))

	after := list()

	assert.NotEqual(t, before["sets/a.yaml"], after["sets/a.yaml"], "a written object has a new marker")
	assert.Equal(t, before["sets/b.yaml"], after["sets/b.yaml"], "another object keeps its marker")
}

func caseVanished(t *testing.T, fix *ListerFixture) {
	t.Helper()

	putAll(t, fix, "sets/a.yaml", "sets/b.yaml")
	require.NoError(t, fix.Backend.Delete("sets/a.yaml"))

	got := listEntries(t, fix.Lister, objectstore.ListRequest{Prefix: setsPrefix})

	assert.Equal(t, []string{"sets/b.yaml"}, pageKeys(got))
}

func caseEntry(t *testing.T, fix *ListerFixture) {
	t.Helper()

	content := []byte("hello flags")

	require.NoError(t, fix.Backend.Put("sets/a.yaml", content))

	got := listEntries(t, fix.Lister, objectstore.ListRequest{Prefix: setsPrefix})
	require.Len(t, got, 1)

	assert.Equal(t, "sets/a.yaml", got[0].Key)
	assert.EqualValues(t, len(content), got[0].Size)

	if fix.NoModified != "" {
		assert.True(t, got[0].Modified.IsZero(), "the store reports no modification time: %s", fix.NoModified)
	} else {
		assert.False(t, got[0].Modified.IsZero(), "the store reports a modification time")
	}

	obj, err := fix.Store.Get(t.Context(), objectstore.GetRequest{Key: got[0].Key, Limit: getLimit})
	require.NoError(t, err)
	assert.Equal(t, content, obj.Bytes)
}

// caseGetMarker: the marker of a Get is the marker that a listing gives for the same bytes, after each write. The
// reader stores the bytes under it; a marker taken from an earlier listing would name the wrong bytes when a write
// comes between the listing and the read.
func caseGetMarker(t *testing.T, fix *ListerFixture) {
	t.Helper()

	key := setsPrefix + "a.yaml"

	markerOfKey := func() string {
		for _, entry := range listEntries(t, fix.Lister, objectstore.ListRequest{Prefix: setsPrefix}) {
			if entry.Key == key {
				return entry.Marker
			}
		}

		require.FailNow(t, "the key is not listed")

		return ""
	}

	contents := []string{"first bytes", "second bytes, longer", "first bytes"}
	seen := make([]string, 0, len(contents))

	for _, content := range contents {
		require.NoError(t, fix.Backend.Put(key, []byte(content)))

		obj, err := fix.Store.Get(t.Context(), objectstore.GetRequest{Key: key, Limit: getLimit})
		require.NoError(t, err)
		require.Equal(t, content, string(obj.Bytes))

		assert.NotEmpty(t, obj.Marker, "a store with a listing says the marker of what it read")
		assert.Equal(t, markerOfKey(), obj.Marker, "the marker of a Get is the one of the listing for the same bytes")

		seen = append(seen, obj.Marker)
	}

	assert.NotEqual(t, seen[0], seen[1], "other bytes, other marker")
}

func caseHead(t *testing.T, fix *ListerFixture) {
	t.Helper()

	putAll(t, fix, "sets/a.yaml")

	listed := listEntries(t, fix.Lister, objectstore.ListRequest{Prefix: setsPrefix})
	require.Len(t, listed, 1)

	if !fix.Lister.CanHead() {
		_, err := fix.Lister.Head(t.Context(), "sets/a.yaml")
		require.ErrorIs(t, err, objectstore.ErrHeadUnsupported)

		return
	}

	head, err := fix.Lister.Head(t.Context(), "sets/a.yaml")
	require.NoError(t, err)
	assert.Equal(t, listed[0], head, "a Head describes the object as a listing does")

	_, err = fix.Lister.Head(t.Context(), "sets/missing.yaml")
	require.ErrorIs(t, err, objectstore.ErrNotFound)
}

// caseManyPages lists one key more than a full page: with no limit, and with a limit above the bound, no page is longer
// than the bound (a page may be shorter), and the keys are every key once, in order.
func caseManyPages(t *testing.T, fix *ListerFixture) {
	t.Helper()

	want := make([]string, 0, manyKeys)

	for i := range manyKeys {
		want = append(want, fmt.Sprintf("%s%04d.yaml", setsPrefix, i))
	}

	putAll(t, fix, want...)

	for _, limit := range []int{0, hugeLimit} {
		var (
			got  []string
			done bool
		)

		req := objectstore.ListRequest{Prefix: setsPrefix, Limit: limit}

		for range manyKeys {
			page, err := fix.Lister.List(t.Context(), req)
			require.NoError(t, err)

			assert.LessOrEqual(
				t,
				len(page.Entries),
				objectstore.MaxPage,
				"limit %d: a page is at most the bound",
				limit,
			)

			got = append(got, pageKeys(page.Entries)...)

			if page.Next == "" {
				done = true

				break
			}

			req.Token = page.Next
		}

		assert.True(t, done, "limit %d: the listing ends with an empty token", limit)
		assert.Equal(t, want, got, "limit %d: every key once, in order", limit)
	}
}

// caseCancelled ends a listing between two pages by cancelling its context: the next request returns an error that
// says the context ended and no entries.
func caseCancelled(t *testing.T, fix *ListerFixture) {
	t.Helper()

	putAll(t, fix, numbered(tokenKeys)...)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	first, err := fix.Lister.List(ctx, objectstore.ListRequest{Prefix: setsPrefix, Limit: tokenLimit})
	require.NoError(t, err)
	require.NotEmpty(t, first.Next)

	cancel()

	page, err := fix.Lister.List(ctx, objectstore.ListRequest{Prefix: setsPrefix, Limit: tokenLimit, Token: first.Next})
	require.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, page.Entries)
}

// caseChangesBetweenPages writes and deletes objects between two pages of one listing. The result is defined: no key
// is in the pages twice, a key that was there all along is in them once, and a key deleted before its page is not in
// them. A key written after the position of the token is in them; one written before it is not.
func caseChangesBetweenPages(t *testing.T, fix *ListerFixture) {
	t.Helper()

	keys := numbered(tokenKeys)

	putAll(t, fix, keys...)

	req := objectstore.ListRequest{Prefix: setsPrefix, Limit: tokenLimit}

	first, err := fix.Lister.List(t.Context(), req)
	require.NoError(t, err)
	require.NotEmpty(t, first.Next)

	// before the position of the token: written, and deleted
	require.NoError(t, fix.Backend.Put(setsPrefix+"000a.yaml", []byte("new")))
	require.NoError(t, fix.Backend.Delete(keys[1]))
	// after it: deleted, and written
	require.NoError(t, fix.Backend.Delete(keys[tokenLimit+1]))
	require.NoError(t, fix.Backend.Put(setsPrefix+"zzz.yaml", []byte("new")))

	got := pageKeys(first.Entries)
	req.Token = first.Next

	rest := listEntries(t, fix.Lister, req)

	got = append(got, pageKeys(rest)...)

	want := append(
		slices.Clone(keys[:tokenLimit]),
		slices.DeleteFunc(
			slices.Clone(keys[tokenLimit:]),
			func(key string) bool { return key == keys[tokenLimit+1] },
		)...)
	want = append(want, setsPrefix+"zzz.yaml")

	assert.Equal(t, want, got)
}
