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
	keys       map[string]struct{}
	connection string
	prefix     string
	entries    []manifestreader.ListEntry
}

// listCache is the listings of one pass, by connection, prefix and limit.
type listCache struct {
	memo map[string]*listed
}

// partialList is a listing that a request limit stopped: the pages it got and where the next one starts. The next
// pass resumes from there, so a listing that is longer than the limit allows still ends.
type partialList struct {
	token   string
	entries []manifestreader.ListEntry
}

// has tells whether a listing of this pass covers the key, and if so whether the key is in it.
func (lc *listCache) has(connection, key string) (bool, bool) {
	covered := false

	for _, got := range lc.memo {
		if got.err == nil && got.connection == connection && strings.HasPrefix(key, got.prefix) {
			if _, ok := got.keys[key]; ok {
				return true, true
			}

			covered = true
		}
	}

	return covered, false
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
		got.keys = make(map[string]struct{}, len(got.entries))
		for _, item := range got.entries {
			got.keys[item.Key] = struct{}{}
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
