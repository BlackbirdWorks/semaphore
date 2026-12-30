package polling

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/ratelimit"
)

// singleKept is the start of the key of a kept answer for one key; no connection name starts with it.
const singleKept = "\x00single\x00"

// folderKept is the start of the key of a kept scan of a folder of the flags.
const folderKept = "\x00folder\x00"

// warnPasses is the number of passes a round may need before the lane tells that the limit is small for its layout.
const warnPasses = 3

// maxGroupPages is the most pages one folder of wanted flag files is listed for in a pass. A folder that holds more
// foreign keys than the pages cover (2,000 keys) does not make the pass page through all of them: the wanted keys not
// yet seen are asked for one by one.
const maxGroupPages = 2

// perKeyRetryPasses is the number of passes a folder that needed a request for each key stays that way before one
// list tries it again: a folder that shrank goes back to one list.
const perKeyRetryPasses = 10

// errCannotList is why a connection could not be listed: its kind has no listing.
var errCannotList = errors.New("the connection cannot list")

// listed is the answer of one listing, kept for the pass: the entries, the set of their keys, or the error.
type listed struct {
	err        error
	keys       map[string]objectstore.ListEntry
	connection string
	prefix     string
	entries    []objectstore.ListEntry
	// carried tells that the pass used a kept listing and made no request for it.
	carried bool
}

// listCache is the listings of one pass, by connection, prefix and limit.
type listCache struct {
	memo map[string]*listed
	// singles are the listings of one key that no listing of the pass covers, by connection and key; nil is a key that
	// the listing did not find, and a key that is not here was not asked for.
	singles map[string]*objectstore.ListEntry
	// refused are the keys whose request failed, alone or with the listing of their folder (a store that cannot answer
	// now, a request limit): they are not asked for again in the pass, so a flag file that many flag set files name
	// costs one request, whatever the answer.
	refused map[string]struct{}
	// collect, when set, gathers the keys that no listing covers instead of asking for them.
	collect wanted
	// named, set with collect, holds the folders (connection and folder) that some flag set file of the pass names a
	// key in, whether the key is asked for or waits in the backoff of a missing file.
	named map[string]struct{}
	// alive holds the connections that answered a request of this pass; dead, those whose confirming list failed.
	alive map[string]struct{}
	dead  map[string]struct{}
}

// partialList is what a lane keeps of a pass that the request limit cut, so that the next pass does not pay again for
// what the cut pass already had. It is one of three things:
//   - a listing that the limit stopped (of the places, or of one folder of the flags): the pages it got and where the
//     next one starts, so a listing longer than the limit allows still ends;
//   - a listing that ended (complete): the next pass uses it with no request and goes on with the reads;
//   - the answer for one key that no listing covers (answered, see [singleKept]): the entry, nil for a key the store
//     does not have.
//
// What is kept belongs to a round: the passes from one fresh listing to the first pass that the limit did not cut. It
// has no age: a round that is open goes on at every pass, and each cut pass makes at least one request of new
// progress, so a round of R requests ends in ceil(R / limit) passes. The round is dropped (the next pass lists fresh)
// by [lane.dropRound].
type partialList struct {
	single   *objectstore.ListEntry
	token    string
	entries  []objectstore.ListEntry
	complete bool
	answered bool
}

// roundMark is what the counters of the lane were at the start of a pass.
type roundMark struct {
	refused, spent, hard int64
}

// wanted collects the keys that no listing of the pass covers, while the units are resolved for the first time.
type wanted map[string]map[string]struct{}

// folderScan is what a scan of a folder got: the entries of the wanted keys, what to keep when a page failed (the token
// of that page and every entry seen), and whether the listing ended.
type folderScan struct {
	found    map[string]objectstore.ListEntry
	keep     *partialList
	complete bool
}

// carriedListing is the listing that the last pass kept, used with no request.
func carriedListing(connection, prefix string, part *partialList) *listed {
	got := &listed{
		connection: connection, prefix: prefix, carried: true, entries: part.entries,
		keys: make(map[string]objectstore.ListEntry, len(part.entries)),
	}

	for _, item := range part.entries {
		got.keys[item.Key] = item
	}

	return got
}

// total is the number of objects that the listings of the pass returned; a kept listing that the pass used made no
// request and is not counted.
func (lc *listCache) total() int {
	total := 0

	for _, one := range lc.memo {
		if one.carried {
			continue
		}

		total += len(one.entries)
	}

	return total
}

func (s *lane) mark() roundMark {
	return roundMark{refused: s.refusals.Load(), spent: s.spent.Load(), hard: s.hard.Load()}
}

// seed makes the answers for single keys that the last cut pass kept the answers of this pass.
func (s *lane) seed(lists *listCache) {
	for key, part := range s.partial {
		if !part.answered {
			continue
		}

		memo := strings.TrimPrefix(key, singleKept)
		lists.singles[memo] = part.single

		delete(s.partial, key)
	}
}

// markValidated records that the round read or revalidated the object; isValidated and anyValidated tell. A read that
// outlives its pass may ask while another pass ends the round, so they go through the lock.
func (s *lane) markValidated(key string) {
	s.validatedMu.Lock()
	defer s.validatedMu.Unlock()

	s.validated[key] = struct{}{}
}

func (s *lane) isValidated(key string) bool {
	s.validatedMu.Lock()
	defer s.validatedMu.Unlock()

	_, ok := s.validated[key]

	return ok
}

func (s *lane) anyValidated() bool {
	s.validatedMu.Lock()
	defer s.validatedMu.Unlock()

	return len(s.validated) > 0
}

// roundOpen tells that a cut pass left a round to go on with.
func (s *lane) roundOpen() bool {
	return s.roundPasses > 0 || s.roundIdle > 0 || len(s.partial) > 0 || s.anyValidated()
}

// beginRound starts a pass for the round: a round that was kept for other places is not the round of these. It returns
// the mark of the counters.
func (s *lane) beginRound(all, sources []SourceSpec) roundMark {
	if s.roundOpen() && (!slices.Equal(all, s.roundAll) || !slices.Equal(sources, s.roundSpecs)) {
		s.dropRound()
	}

	s.roundAll, s.roundSpecs = all, sources

	return s.mark()
}

// dropRound forgets what the round kept: the next pass lists fresh.
func (s *lane) dropRound() {
	clear(s.partial)
	s.validatedMu.Lock()
	clear(s.validated)
	s.validatedMu.Unlock()

	s.roundPasses, s.roundIdle, s.roundWarned = 0, 0, false
}

// carry ends a pass for the round. A pass that the limit did not cut ends the round. A pass that a store error (other
// than the limit) or the end of the relay stopped drops it. A cut pass keeps everything it paid for: every listing that
// ended and every answer for one key, with the token of a listing that did not end.
func (s *lane) carry(ctx context.Context, lists *listCache, from roundMark) {
	now := s.mark()

	switch {
	case ctx.Err() != nil || now.hard != from.hard, now.refused == from.refused:
		s.dropRound()

		return
	}

	if now.spent == from.spent {
		// No request was paid: the budget was spent before the pass (another lane, or an asked pass in the same second).
		// Such a pass changes nothing and the round stays open, however many come in a row. There is no idle limit on
		// purpose: passes that come faster than the limiter refills would otherwise drop the round every time and
		// never serve a set. Nothing needs one to end the round: the first pass the limit does not cut ends it, and
		// the limiter refills (limit x elapsed seconds), so a cut pass that comes after a full second pays for a
		// request. A limiter that never lets a request through has nothing to serve and nothing to lose.
		s.roundIdle++
	} else {
		s.roundIdle = 0
		s.roundPasses++
	}

	for memo, got := range lists.memo {
		if got.err == nil {
			s.partial[memo] = &partialList{entries: got.entries, complete: true}
		}
	}

	for memo, item := range lists.singles {
		s.partial[singleKept+memo] = &partialList{single: item, answered: true}
	}

	s.warnRound(ctx, now.refused-from.refused)
}

// warnRound tells the operator, once for a round, that the round has needed more than [warnPasses] passes: the limit
// is small for the layout of the places. refused is the number of requests that the last pass was refused: at least
// that many are still to make.
func (s *lane) warnRound(ctx context.Context, refused int64) {
	if s.roundPasses <= warnPasses || s.roundWarned {
		return
	}

	s.roundWarned = true

	connection, limit := s.smallestLimit()

	s.log.LogAttrs(ctx, slog.LevelWarn,
		"flag source: the request limit is small for this layout, a round of reads needs many polls",
		slog.String("source", s.scope.String()), slog.String("kind", "object store"),
		slog.String("connection", connection), slog.Int("limit", limit),
		slog.Int("passes", s.roundPasses), slog.Int64("requests_still_to_make", refused))
}

// smallestLimit is the connection with the smallest request limit, and the limit.
func (s *lane) smallestLimit() (string, int) {
	name, limit := "", 0

	for _, connection := range slices.Sorted(maps.Keys(s.backends)) {
		limited, ok := s.backends[connection].Store.(*ratelimit.Store)
		if !ok || limited.PerSecond() <= 0 {
			continue
		}

		if limit == 0 || limited.PerSecond() < limit {
			name, limit = connection, limited.PerSecond()
		}
	}

	return name, limit
}

// note counts the outcome of a request that the running pass made itself (see [lane.noteOf]).
func (s *lane) note(err error) {
	s.mu.Lock()
	pass := s.started
	s.mu.Unlock()

	s.noteOf(pass, err)
}

// noteOf counts the outcome of a request of the pass of that number: one that the limit refused cuts the pass; one
// that the store answered (an object that is missing or not modified are answers) is progress; any other failure of
// the store (a failed round trip, an error of the store) stops the round, as what it kept may not be what the store
// holds. A read that its pass left behind says nothing of what a later pass was told.
func (s *lane) noteOf(pass uint64, err error) {
	var fetch *objectstore.FetchError

	if errors.As(err, &fetch) && fetch.RetryAfter > 0 {
		s.noteAsked(fetch.RetryAfter)
	}

	switch {
	case err == nil, errors.Is(err, objectstore.ErrNotFound), errors.Is(err, objectstore.ErrNotModified):
	case fetch != nil && fetch.Held:
		s.markPass(pass, &s.storeHeld)
	default:
		s.markPass(pass, &s.otherFailed)
	}

	switch {
	case err == nil, errors.Is(err, objectstore.ErrNotFound), errors.Is(err, objectstore.ErrNotModified):
		s.spent.Add(1)
	case errors.Is(err, ratelimit.ErrRateLimited):
		s.refusals.Add(1)
	case errors.As(err, &fetch) && !fetch.Retryable:
		// the store answered that it refuses this object: a fact about the object
		s.spent.Add(1)
	default:
		s.hard.Add(1)
	}
}

// markPass sets a flag of the pass of that number, unless a newer pass began: under the lock that the start of a pass
// clears the flags under.
func (s *lane) markPass(pass uint64, flag *atomic.Bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if pass == s.started {
		flag.Store(true)
	}
}

// lookup tells whether a listing of this pass covers the key, and the entry of the key when it is in it.
func (lc *listCache) lookup(connection, key string) (bool, *objectstore.ListEntry) {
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
func (s *lane) prefetch(ctx context.Context, lists *listCache, keys wanted) {
	groups := uncoveredByFolder(lists, keys)

	// a folder stays per key only while some flag set file still names a key in it (a file waiting in the backoff of a
	// missing file counts), and not for longer than perKeyRetryPasses passes: then the folder is listed again
	next := map[string]uint64{}

	for group, since := range s.perKeyFolders {
		if _, named := lists.named[group]; named {
			next[group] = since
		}
	}

	for _, group := range slices.Sorted(maps.Keys(groups)) {
		connection, folder, _ := strings.Cut(group, "\x00")
		members := groups[group]
		slices.Sort(members)

		since, perKey := next[group]
		if perKey && s.roundNo-since >= perKeyRetryPasses {
			perKey = false

			delete(next, group)
		}

		if len(members) == 1 || perKey {
			for _, key := range members {
				s.probe(ctx, lists, connection, key)
			}

			continue
		}

		if s.listFolder(ctx, lists, connection, folder, members) {
			next[group] = s.roundNo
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

			if _, known := lists.singles[connection+"\x00"+key]; known {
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
func (s *lane) listFolder(
	ctx context.Context, lists *listCache, connection, folder string, members []string,
) bool {
	ctx, endRequest := s.request(ctx)
	defer endRequest()

	backend, known := s.backends[connection]
	if !known || backend.Lister == nil {
		return false
	}

	fkey := folderKept + connection + "\x00" + folder

	scanned, scanErr := s.scanFolder(ctx, backend.Lister, folder, members, s.partial[fkey])
	found, scan, complete := scanned.found, scanned.keep, scanned.complete
	failed := scanErr != nil

	// a scan that the limit cut goes on from its page token at the next pass, like the listing of the places
	if errors.Is(scanErr, ratelimit.ErrRateLimited) {
		s.partial[fkey] = scan
	} else {
		delete(s.partial, fkey)
	}

	fellBack := false

	if !failed {
		lists.alive[connection] = struct{}{}
	}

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

// scanFolder reads the pages of a folder, and returns the entries of the wanted keys that they show, what to keep when
// a page failed (the token of that page and every entry seen), whether the listing ended, and the error of a page that
// failed (the pages that came before it still count). A kept scan of an earlier pass goes on from its token.
func (s *lane) scanFolder(
	ctx context.Context, lister objectstore.Lister, folder string, members []string, prior *partialList,
) (folderScan, error) {
	found := map[string]objectstore.ListEntry{}

	var (
		token string
		seen  []objectstore.ListEntry
	)

	if prior != nil {
		token, seen = prior.token, slices.Clone(prior.entries)
		addWanted(found, seen, members)

		if len(members) > 0 && len(found) == len(members) {
			return folderScan{found: found}, nil
		}
	}

	for range maxGroupPages {
		page, err := lister.List(ctx, objectstore.ListRequest{Prefix: folder, Delimiter: "/", Token: token})

		s.note(err)

		if err != nil {
			return folderScan{found: found, keep: &partialList{token: token, entries: seen}},
				fmt.Errorf("list folder: %w", err)
		}

		seen = append(seen, page.Entries...)
		addWanted(found, page.Entries, members)

		if page.Next == "" {
			return folderScan{found: found, complete: true}, nil
		}

		if len(found) == len(members) {
			break
		}

		token = page.Next
	}

	return folderScan{found: found}, nil
}

// addWanted adds the entries of the wanted keys (members is sorted) to found.
func addWanted(found map[string]objectstore.ListEntry, entries []objectstore.ListEntry, members []string) {
	for _, item := range entries {
		if _, wantedKey := slices.BinarySearch(members, item.Key); wantedKey {
			found[item.Key] = item
		}
	}
}

// probe asks the store for one key that no listing of the pass covers: its marker, size and modification time are
// those of a listing, so an object outside the prefix of every source is noticed like one inside it (an unchanged
// object costs no read, and a file written again with the same bytes is noticed too). The cheapest request that says it
// is used: a HEAD when the store has one, else a listing of the one key. A failed request says nothing: the key is read
// instead and its time is the one of the read.
func (s *lane) probe(ctx context.Context, lists *listCache, connection, key string) {
	ctx, endRequest := s.request(ctx)
	defer endRequest()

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

	if _, down := lists.dead[connection]; down {
		lists.refused[memo] = struct{}{}

		return
	}

	if backend.Lister.CanHead() {
		item, err := backend.Lister.Head(ctx, key)

		s.note(err)

		switch {
		case err == nil:
			lists.alive[connection] = struct{}{}
			lists.singles[memo] = &item
		case errors.Is(err, objectstore.ErrNotFound):
			s.confirmAbsent(ctx, lists, connection, memo, key)
		default:
			// the object is read next ([lane.locate] finds it not covered): that read counts it when it gives up
			lists.refused[memo] = struct{}{}
		}

		return
	}

	// the keys are sorted: the key itself, when it exists, comes before every other key that starts with it
	page, err := backend.Lister.List(ctx, objectstore.ListRequest{Prefix: key, Limit: 1})

	s.note(err)

	if err != nil {
		lists.refused[memo] = struct{}{}

		return
	}

	lists.alive[connection] = struct{}{}

	var found *objectstore.ListEntry

	if len(page.Entries) > 0 && page.Entries[0].Key == key {
		found = &page.Entries[0]
	}

	lists.singles[memo] = found
}

// confirmAbsent settles a HEAD that said the key is missing. A HEAD cannot tell a missing bucket from a missing key (no
// error body), so when no request of this pass succeeded on the connection yet, one list of the key asks again: it
// names a missing bucket, and then the key is refused (read instead, and the read reports the store error) and the
// rest of the connection costs nothing for the pass. Once a request of the connection succeeded, a 404 is a missing
// key.
func (s *lane) confirmAbsent(ctx context.Context, lists *listCache, connection, memo, key string) {
	ctx, endRequest := s.request(ctx)
	defer endRequest()

	if _, ok := lists.alive[connection]; ok {
		lists.singles[memo] = nil

		return
	}

	page, err := s.backends[connection].Lister.List(ctx, objectstore.ListRequest{Prefix: key, Limit: 1})

	s.note(err)

	if err != nil {
		lists.dead[connection] = struct{}{}
		lists.refused[memo] = struct{}{}

		return
	}

	lists.alive[connection] = struct{}{}

	var found *objectstore.ListEntry

	if len(page.Entries) > 0 && page.Entries[0].Key == key {
		// the list sees it after all: its entry is as good as a HEAD
		found = &page.Entries[0]
	}

	lists.singles[memo] = found
}

// single is what the pass knows of a key that no listing covers: whether the store answered, and the entry (nil when
// the key is not there).
func (lc *listCache) single(connection, key string) (bool, *objectstore.ListEntry) {
	item, ok := lc.singles[connection+"\x00"+key]

	return ok, item
}

// list lists one prefix once per pass, page by page, with at most maxKeys keys. A failure is in the answer, so that
// the caller can tell a problem of the prefix from a failed store. A listing that the request limit of the connection
// refused keeps its pages, and the next call resumes from the last one.
func (s *lane) list(ctx context.Context, lists *listCache, connection, prefix string, maxKeys int) *listed {
	ctx, endRequest := s.request(ctx)
	defer endRequest()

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
		if part.complete {
			// the last pass ended this listing and was cut: go on with the reads, ask for nothing
			delete(s.partial, memo)

			lists.alive[connection] = struct{}{}
			lists.memo[memo] = carriedListing(connection, prefix, part)

			return lists.memo[memo]
		}

		token, got.entries = part.token, part.entries
	}

	for {
		page, err := backend.Lister.List(ctx, objectstore.ListRequest{Prefix: prefix, Token: token})

		s.note(err)

		if err != nil {
			got.err = err

			s.countExhausted(err)
			s.keepPartial(memo, err, token, got)

			break
		}

		got.entries = append(got.entries, page.Entries...)

		if len(got.entries) > maxKeys {
			got.err = ErrTooManyKeys
			// every request worked: nothing else counts this failure for [lane.answerOf]
			s.otherFailed.Store(true)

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
		lists.alive[connection] = struct{}{}

		got.keys = make(map[string]objectstore.ListEntry, len(got.entries))
		for _, item := range got.entries {
			got.keys[item.Key] = item
		}
	}

	lists.memo[memo] = got

	return got
}

// keepPartial remembers the pages of a listing that the request limit refused; any other failure forgets them, as the
// listing starts again.
func (s *lane) keepPartial(memo string, err error, token string, got *listed) {
	if errors.Is(err, ratelimit.ErrRateLimited) {
		s.partial[memo] = &partialList{token: token, entries: got.entries}

		return
	}

	delete(s.partial, memo)
}
