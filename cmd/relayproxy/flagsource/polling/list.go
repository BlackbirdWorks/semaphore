package polling

import (
	"context"
	"errors"
	"fmt"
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
	// refused are the keys whose listing of one key failed (a store that cannot list now, a request limit): they are not
	// asked for again in the pass, so a flag file that many flag set files name costs one request, whatever the answer.
	refused map[string]struct{}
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

// listOne asks the store for the one key that no listing of the pass covers: its marker, size and modification time are
// those of a listing, so an object outside the prefix of every source is noticed like one inside it (an unchanged
// object costs no read, and a file written again with the same bytes is noticed too). A store that cannot list, or a
// listing that fails, says nothing: the key is read instead and its time is the one of the read.
func (s *Source) listOne(
	ctx context.Context,
	lists *listCache,
	connection, key string,
) (bool, *manifestreader.ListEntry) {
	memo := connection + "\x00" + key
	if item, ok := lists.singles[memo]; ok {
		return true, item
	}

	if _, failed := lists.refused[memo]; failed {
		return false, nil
	}

	backend, ok := s.backends[connection]
	if !ok || backend.Lister == nil {
		return false, nil
	}

	// the keys are sorted: the key itself, when it exists, comes before every other key that starts with it
	page, err := backend.Lister.List(ctx, manifestreader.ListRequest{Prefix: key, Limit: 1})
	if err != nil {
		lists.refused[memo] = struct{}{}

		return false, nil
	}

	var found *manifestreader.ListEntry

	if len(page.Entries) > 0 && page.Entries[0].Key == key {
		found = &page.Entries[0]
	}

	lists.singles[memo] = found

	return true, found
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
