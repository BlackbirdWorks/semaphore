package polling

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
	"github.com/blackbirdworks/semaphore/internal/ratelimit"
)

// errCannotList is why a connection could not be listed: its kind has no listing.
var errCannotList = errors.New("the connection cannot list")

// listed is the answer of one listing, kept for the pass: the entries, the set of their keys, or the error.
type listed struct {
	err        error
	keys       map[string]manifestreader.ListEntry
	connection string
	prefix     string
	entries    []manifestreader.ListEntry
}

// listCache is the listings of one pass, by connection, prefix and limit.
type listCache struct {
	memo map[string]*listed
	// singles are the listings of one key that no listing of the pass covers, by connection and key; nil is a key that
	// the listing did not find, and a key that is not here was not asked for.
	singles map[string]*manifestreader.ListEntry
	// refused are the keys whose request failed, alone or with the listing of their folder (a store that cannot answer
	// now, a request limit): they are not asked for again in the pass, so a flag file that many flag set files name
	// costs one request, whatever the answer.
	refused map[string]struct{}
	// collect, when set, gathers the keys that no listing covers instead of asking for them.
	collect wanted
}

// partialList is a listing that a request limit stopped: the pages it got and where the next one starts. The next
// pass resumes from there, so a listing that is longer than the limit allows still ends.
type partialList struct {
	token   string
	entries []manifestreader.ListEntry
}

// lookup tells whether a listing of this pass covers the key, and the entry of the key when it is in it.
func (lc *listCache) lookup(connection, key string) (bool, *manifestreader.ListEntry) {
	covered := false

	for _, got := range lc.memo {
		if got.err != nil || got.connection != connection || !strings.HasPrefix(key, got.prefix) {
			continue
		}

		covered = true

		if item, ok := got.keys[key]; ok {
			return true, &item
		}
	}

	return covered, nil
}

// maxGroupPages is the most pages one folder of wanted flag files is listed for in a pass. A folder that holds more
// foreign keys than the pages cover (2,000 keys) does not make the pass page through all of them: the wanted keys not
// yet seen are asked for one by one.
const maxGroupPages = 2

// wanted collects the keys that no listing of the pass covers, while the units are resolved for the first time.
type wanted map[string]map[string]struct{}

// add notes a key of a connection.
func (w wanted) add(connection, key string) {
	if w[connection] == nil {
		w[connection] = map[string]struct{}{}
	}

	w[connection][key] = struct{}{}
}

// folderOf is the parent folder of a key: the key up to and including its last slash; empty for a key at the root.
func folderOf(key string) string { return key[:strings.LastIndex(key, "/")+1] }

// prefetch asks the store about the flag files that no listing of the pass covers, folder by folder. The answers are
// kept for the pass in lists, so the units resolved afterwards find them: one list for a folder with several such
// files, one request for a folder with one. It reads nothing and decides nothing for a flag set file.
func (s *Source) prefetch(ctx context.Context, lists *listCache, keys wanted) {
	groups := uncoveredByFolder(lists, keys)

	// a folder that no flag file is wanted in this pass (they are all missing and waiting, or covered) is not forgotten
	next := map[string]struct{}{}

	for group := range s.perKeyFolders {
		if _, wantedNow := groups[group]; !wantedNow {
			next[group] = struct{}{}
		}
	}

	for _, group := range slices.Sorted(maps.Keys(groups)) {
		connection, folder, _ := strings.Cut(group, "\x00")
		members := groups[group]
		slices.Sort(members)

		_, perKey := s.perKeyFolders[group]
		if len(members) == 1 || perKey {
			for _, key := range members {
				s.probe(ctx, lists, connection, key)
			}

			if perKey {
				next[group] = struct{}{}
			}

			continue
		}

		if s.listFolder(ctx, lists, connection, folder, members) {
			next[group] = struct{}{}
		}
	}

	s.perKeyFolders = next
}

// uncoveredByFolder groups the wanted keys that no listing of the pass covers by connection and folder.
func uncoveredByFolder(lists *listCache, keys wanted) map[string][]string {
	groups := map[string][]string{}

	for connection, set := range keys {
		for key := range set {
			if covered, _ := lists.lookup(connection, key); covered {
				continue
			}

			group := connection + "\x00" + folderOf(key)
			groups[group] = append(groups[group], key)
		}
	}

	return groups
}

// listFolder lists a folder for the keys wanted in it, at most [maxGroupPages] pages, and stops early when every wanted
// key was seen. A key that the pages did not show, while the listing did not end, is asked for alone: the folder holds
// more foreign keys than the pages cover. It tells whether that happened.
func (s *Source) listFolder(
	ctx context.Context, lists *listCache, connection, folder string, members []string,
) bool {
	backend, known := s.backends[connection]
	if !known || backend.Lister == nil {
		return false
	}

	found, complete, failed := scanFolder(ctx, backend.Lister, folder, members)
	fellBack := false

	for _, key := range members {
		memo := connection + "\x00" + key

		switch item, seen := found[key]; {
		case seen:
			lists.singles[memo] = &item
		case complete || len(found) == len(members):
			lists.singles[memo] = nil
		case failed:
			// like a failed listing of one key: the key is read instead, and the read tells what the store says
			lists.refused[memo] = struct{}{}
		default:
			fellBack = true

			s.probe(ctx, lists, connection, key)
		}
	}

	return fellBack
}

// scanFolder reads the pages of a folder, and returns the entries of the wanted keys that they show, whether the
// listing ended, and whether a page failed (the pages that came before it still count).
func scanFolder(
	ctx context.Context, lister manifestreader.Lister, folder string, members []string,
) (map[string]manifestreader.ListEntry, bool, bool) {
	found := map[string]manifestreader.ListEntry{}

	var token string

	for range maxGroupPages {
		page, err := lister.List(ctx, manifestreader.ListRequest{Prefix: folder, Token: token})
		if err != nil {
			return found, false, true
		}

		for _, item := range page.Entries {
			if _, wantedKey := slices.BinarySearch(members, item.Key); wantedKey {
				found[item.Key] = item
			}
		}

		if page.Next == "" {
			return found, true, false
		}

		if len(found) == len(members) {
			break
		}

		token = page.Next
	}

	return found, false, false
}

// probe asks the store for one key that no listing of the pass covers: its marker, size and modification time are
// those of a listing, so an object outside the prefix of every source is noticed like one inside it (an unchanged
// object costs no read, and a file written again with the same bytes is noticed too). The cheapest request that says it
// is used: a HEAD when the store has one, else a listing of the one key. A failed request says nothing: the key is read
// instead and its time is the one of the read.
func (s *Source) probe(ctx context.Context, lists *listCache, connection, key string) {
	memo := connection + "\x00" + key
	if _, ok := lists.singles[memo]; ok {
		return
	}

	if _, failed := lists.refused[memo]; failed {
		return
	}

	backend, ok := s.backends[connection]
	if !ok || backend.Lister == nil {
		return
	}

	if backend.Lister.CanHead() {
		item, err := backend.Lister.Head(ctx, key)

		switch {
		case err == nil:
			lists.singles[memo] = &item
		case errors.Is(err, manifestreader.ErrNotFound):
			lists.singles[memo] = nil
		default:
			lists.refused[memo] = struct{}{}
		}

		return
	}

	// the keys are sorted: the key itself, when it exists, comes before every other key that starts with it
	page, err := backend.Lister.List(ctx, manifestreader.ListRequest{Prefix: key, Limit: 1})
	if err != nil {
		lists.refused[memo] = struct{}{}

		return
	}

	var found *manifestreader.ListEntry

	if len(page.Entries) > 0 && page.Entries[0].Key == key {
		found = &page.Entries[0]
	}

	lists.singles[memo] = found
}

// single is what the pass knows of a key that no listing covers: whether the store answered, and the entry (nil when
// the key is not there).
func (lc *listCache) single(connection, key string) (bool, *manifestreader.ListEntry) {
	item, ok := lc.singles[connection+"\x00"+key]

	return ok, item
}

// list lists one prefix once per pass, page by page, with at most maxKeys keys. A failure is in the answer, so that
// the caller can tell a problem of the prefix from a failed store. A listing that the request limit of the connection
// refused keeps its pages, and the next call resumes from the last one.
func (s *Source) list(ctx context.Context, lists *listCache, connection, prefix string, maxKeys int) *listed {
	memo := fmt.Sprintf("%s\x00%s\x00%d", connection, prefix, maxKeys)
	if found, ok := lists.memo[memo]; ok {
		return found
	}

	backend, ok := s.backends[connection]
	if !ok || backend.Lister == nil {
		return &listed{err: fmt.Errorf("%w: %q", errCannotList, connection)}
	}

	got := &listed{connection: connection, prefix: prefix}

	var token string

	if part := s.partial[memo]; part != nil {
		token, got.entries = part.token, part.entries
	}

	for {
		page, err := backend.Lister.List(ctx, manifestreader.ListRequest{Prefix: prefix, Token: token})
		if err != nil {
			got.err = err

			s.keepPartial(memo, err, token, got.entries)

			break
		}

		got.entries = append(got.entries, page.Entries...)

		if len(got.entries) > maxKeys {
			got.err = ErrTooManyKeys

			delete(s.partial, memo)

			break
		}

		if page.Next == "" {
			delete(s.partial, memo)

			break
		}

		token = page.Next
	}

	if got.err != nil {
		got.entries = nil
	} else {
		got.keys = make(map[string]manifestreader.ListEntry, len(got.entries))
		for _, item := range got.entries {
			got.keys[item.Key] = item
		}
	}

	lists.memo[memo] = got

	return got
}

// keepPartial remembers the pages of a listing that the request limit refused; any other failure forgets them, as the
// listing starts again.
func (s *Source) keepPartial(memo string, err error, token string, entries []manifestreader.ListEntry) {
	if errors.Is(err, ratelimit.ErrRateLimited) {
		s.partial[memo] = &partialList{token: token, entries: entries}

		return
	}

	delete(s.partial, memo)
}
