package polling

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/ratelimit"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

// located is an object a flag set file names: where it is, and what the listing said of it when it came from one.
type located struct {
	modified time.Time
	kind     flagsource.FileKind
	ref      flagsource.Ref
	marker   string
	size     int64
	// explicit tells that a flag set file named the key itself; absent, that a listing of the pass does not have it (or
	// that it was missing lately and is not looked for yet); probed, that a listing of this key alone said so.
	explicit bool
	absent   bool
	probed   bool
}

// unit is one flag set file of a pass.
type unit struct {
	// modified is the modification time of the flag set file that its listing gave.
	modified time.Time
	problem  *problem
	file     *flagsource.SetFile
	ent      *entry
	marker   string
	scope    flagsource.Scope
	ref      flagsource.Ref
	files    []located
	// rank is the precedence of the source the flag set file belongs to.
	rank int
}

// passResult is what a pass found: the events, ending with the event of the end of the pass, and what did not work in
// a way that a retry may fix (the places that could not be listed, the connections that could not be read).
type passResult struct {
	offers  []offer
	trouble []string
	end     flagsource.Event
	listed  int
	stamp   uint64
	changed int
}

// offer is the state of one flag set file as a pass read it, and its signature (the version it stands for).
type offer struct {
	sig   string
	event flagsource.Event
	rank  int
}

// discovery is what the listings of a pass found: the flag set files to read, the keys that are none, and the places
// that could not be listed.
type discovery struct {
	wants []want
	// listed are the flag set files that the listings found and that another source owns; named are the ones that a
	// source names (it is not listed) and that another source owns. This lane reads none of them.
	listed     []flagsource.Ref
	named      []flagsource.Ref
	ignored    []string
	incomplete []flagsource.Incomplete
}

func (u *unit) failf(format string, args ...any) {
	if u.problem == nil {
		u.problem = problemf(flagsource.ReasonUnresolved, format, args...)
	}
}

// compute runs one pass. A place that cannot be listed does not fail the pass: it is named in its end event and the
// other places go on. It changes nothing that the status shows; what it reads stays in the caches for the next pass.
func (s *lane) compute(ctx context.Context) (*passResult, error) {
	// the stores count their repeated reads in the lists and heads of the pass as in its reads
	ctx = objectstore.WithRereadCounter(ctx, &s.rereads)
	stamp := s.seq.Load()
	all, sources := s.places()

	s.misCount()

	lists := &listCache{
		memo: map[string]*listed{}, singles: map[string]*objectstore.ListEntry{},
		refused: map[string]struct{}{}, named: map[string]struct{}{}, alive: map[string]struct{}{},
		dead: map[string]struct{}{},
	}

	from := s.beginRound(all, sources)

	s.seed(lists)

	defer s.carry(ctx, lists, from)

	found, err := s.discover(ctx, sources, all, lists)
	if err != nil {
		return nil, err
	}

	setWants, ignored, incomplete := found.wants, found.ignored, found.incomplete

	bud := newBudgets(s.cfg.MaxObjects, s.cfg.MaxTotalBytes)

	reads := newTally()

	setEntries, setDown, err := s.loadAll(ctx, setWants, bud, reads)
	if err != nil {
		return nil, err
	}

	units, err := s.units(ctx, setWants, setEntries, lists)
	if err != nil {
		return nil, err
	}

	// a source over its budget is not read to the end: nothing of that source changes in this pass, and no other
	// source is told
	incomplete = withOver(incomplete, bud)
	units = slices.DeleteFunc(units, func(unt *unit) bool { return inIncomplete(incomplete, unt.ref) })

	fileWants := s.fileWants(units)

	s.noteTouched(setWants, fileWants)

	fileEntries, fileDown, err := s.loadAll(ctx, fileWants, bud, reads)
	if err != nil {
		return nil, err
	}

	s.dropMarks()

	incomplete = withOver(incomplete, bud)
	units = slices.DeleteFunc(units, func(unt *unit) bool { return inIncomplete(incomplete, unt.ref) })

	s.noteMisses(units, fileEntries)

	offers := offersOf(units, fileEntries)

	cut := s.refusals.Load() != from.refused
	s.keep(setEntries, fileEntries, cut)

	trouble := s.passTrouble(incomplete, setDown, fileDown, reads)
	s.forgetSlow(trouble, cut, units, setWants, fileWants)

	// what the lane lists is present, whether it reads the file or another lane does (see [merged])
	present := presentOf(units, found.listed)
	s.named = found.named

	event := flagsource.Event{
		Kind: flagsource.KindPass, Present: sortedRefs(present), IgnoredCount: len(ignored), Incomplete: incomplete,
		Ignored: ignored[:min(len(ignored), flagsource.MaxIgnored)],
	}

	return &passResult{
		end: event, offers: offers, stamp: stamp,
		trouble: trouble,
		listed:  lists.total(),
	}, nil
}

// passTrouble is [troubleOf] for a pass that was read. A place that is over its budget is a failure of its own, not a
// held request.
func (s *lane) passTrouble(
	incomplete []flagsource.Incomplete, setDown, fileDown map[string]string, reads *tally,
) []string {
	for i := range incomplete {
		if incomplete[i].Reason == flagsource.ReasonOverBudget {
			s.otherFailed.Store(true)
		}
	}

	return troubleOf(incomplete, setDown, fileDown, reads.silent(setDown, fileDown))
}

// presentOf are the flag set files that the lane reads and the ones that it lists and another lane reads.
func presentOf(units []*unit, listed []flagsource.Ref) []flagsource.Ref {
	present := make([]flagsource.Ref, 0, len(units)+len(listed))
	for _, unt := range units {
		present = append(present, unt.ref)
	}

	return append(present, listed...)
}

// withOver adds the sources that are over their budget and are not in the list yet.
func withOver(incomplete []flagsource.Incomplete, bud *budgets) []flagsource.Incomplete {
	for _, scope := range bud.overScopes() {
		if slices.ContainsFunc(incomplete, func(inc flagsource.Incomplete) bool { return inc.Scope == scope }) {
			continue
		}

		incomplete = append(incomplete, flagsource.Incomplete{
			Scope: scope, Reason: flagsource.ReasonOverBudget,
			Detail: fmt.Sprintf(
				"the source reads more than its budget of %d objects or %d bytes in one pass",
				bud.maxObjects,
				bud.maxBytes,
			),
		})
	}

	return incomplete
}

// troubleOf words what did not work in a pass: the places that could not be listed and the connections that could
// not be read. It names places and connections, never content.
func troubleOf(incomplete []flagsource.Incomplete, downs ...map[string]string) []string {
	var out []string

	for _, inc := range incomplete {
		out = append(out, "cannot list "+inc.Scope.String()+": "+inc.Detail)
	}

	seen := map[string]struct{}{}

	for _, down := range downs {
		for connection, detail := range down {
			if _, dup := seen[connection]; dup {
				continue
			}

			seen[connection] = struct{}{}

			out = append(out, "cannot read the connection "+flagsource.Shown(connection)+": "+detail)
		}
	}

	slices.Sort(out)

	return out
}

// misCount advances the number of the pass for the backoff of missing files (the number of the events is the one of
// the delivered passes).
func (s *lane) misCount() { s.roundNo++ }

// inIncomplete tells whether a flag set file is in a place that could not be listed.
func inIncomplete(incomplete []flagsource.Incomplete, ref flagsource.Ref) bool {
	return slices.ContainsFunc(incomplete, func(inc flagsource.Incomplete) bool { return inc.Scope.Contains(ref) })
}

// offersOf builds the state of every unit, in the order of the keys. The outlet decides which of them go out.
func offersOf(units []*unit, files map[string]*entry) []offer {
	slices.SortFunc(units, func(a, b *unit) int { return strings.Compare(a.ref.String(), b.ref.String()) })

	out := make([]offer, 0, len(units))

	for _, unt := range units {
		event, sig := eventOf(unt, files)
		out = append(out, offer{event: event, sig: sig, rank: unt.rank})
	}

	return out
}

func eventOf(unt *unit, files map[string]*entry) (flagsource.Event, string) {
	if unt.problem != nil {
		event := flagsource.Event{
			Kind: flagsource.KindUnreadable, Set: unt.ref, Marker: unt.marker, Reason: unt.problem.reason,
			Detail: unt.problem.msg,
		}

		if unt.file != nil {
			// the problem is one of the files it names: its own claims are known
			event.Bytes = unt.ent.body
		}

		if event.Reason == flagsource.ReasonTimeout && len(event.Bytes) == 0 {
			// a timeout keeps the last good version and carries no bytes: neither a new listing marker while the read
			// waits or runs nor the shift between waiting for a reader and running past the bound is a new state
			return event, signature("u", string(event.Reason), rankText(unt.rank))
		}

		return event, signature(
			"u",
			unt.ent.ident(unt.marker),
			string(event.Reason),
			event.Detail,
			rankText(unt.rank),
		)
	}

	event := flagsource.Event{
		Kind:     flagsource.KindSet,
		Set:      unt.ref,
		Marker:   unt.marker,
		Bytes:    unt.ent.body,
		Modified: unt.modified,
		Rank:     unt.rank,
	}
	parts := []string{"s", unt.ent.ident(unt.marker), rankText(unt.rank), timeText(unt.modified)}

	var (
		firstProblem *flagsource.Event
		firstFile    string
	)

	for pos, loc := range unt.files {
		w := want{kind: string(loc.kind), ref: loc.ref}
		ent := files[w.cacheKey()]

		if ent.problem != nil {
			detail := fmt.Sprintf("%s %s: %s", loc.kind, flagsource.Label(loc.ref.String()), ent.problem.msg)
			event.Failed = append(event.Failed, flagsource.FileFailure{
				Ref: loc.ref, Kind: loc.kind, Reason: ent.problem.reason, Detail: detail, Position: pos,
			})
			parts = append(parts, "f", loc.ref.String(), string(ent.problem.reason), detail)

			if firstProblem == nil {
				firstFile = string(loc.kind) + " " + loc.ref.String()
				firstProblem = &flagsource.Event{
					Kind: flagsource.KindUnreadable, Set: unt.ref, Marker: unt.marker, Reason: ent.problem.reason,
					Detail: detail, Bytes: unt.ent.body,
				}
			}

			continue
		}

		// the listing says when the object was written; a store that does not list says it with the read
		modified := loc.modified
		if modified.IsZero() {
			modified = ent.modified
		}

		event.Files = append(
			event.Files,
			flagsource.File{Ref: loc.ref, Kind: loc.kind, Marker: ent.marker(), Bytes: ent.body, Modified: modified},
		)
		parts = append(parts, loc.ref.String(), ent.ident(ent.marker()), timeText(modified))
	}

	if firstProblem != nil && len(event.Files) == 0 {
		// none of the files could be read: nothing of the flag set file is new
		if firstProblem.Reason == flagsource.ReasonTimeout {
			return *firstProblem, signature(
				"u", unt.ent.ident(unt.marker), string(firstProblem.Reason), firstFile,
			)
		}

		return *firstProblem, signature(
			"u", unt.ent.ident(unt.marker), string(firstProblem.Reason), firstProblem.Detail,
		)
	}

	return event, signature(parts...)
}

// identOf is what identifies the content of an object in the signature of a state: a digest of its bytes, so that the
// form of a marker (a listing says `"tag"/size`, a read says `"tag"`) never makes the same content a new state. An
// object with no bytes is identified by the entity tag of its marker.
func identOf(body []byte, marker string) string {
	if len(body) > 0 {
		sum := sha256.Sum256(body)

		return hex.EncodeToString(sum[:12])
	}

	if strings.HasPrefix(marker, `"`) {
		if end := strings.Index(marker[1:], `"`); end >= 0 {
			return marker[:end+2]
		}
	}

	return marker
}

// rankText is the rank of a source as the signature of an event holds it.
func rankText(rank int) string { return strconv.Itoa(rank) }

// timeText is a modification time as the signature of an event holds it: a file written again with the same bytes is a
// new event, so that the date of its flag set moves on every replica.
func timeText(when time.Time) string {
	if when.IsZero() {
		return ""
	}

	return strconv.FormatInt(when.UnixNano(), 10)
}

// rankOf is the precedence of the flag set file: 1 plus the position of the first source that contains it.
func rankOf(sources []SourceSpec, ref flagsource.Ref) int {
	for idx, src := range sources {
		if contains(src, ref) {
			return idx + 1
		}
	}

	return len(sources) + 1
}

// contains tells whether the source holds the flag set file: a source with a key holds that key; a source with a prefix
// holds the keys under it that its listing picks (a listing skips a file whose name starts with a dot, so a prefix does
// not hold it: only a source that names the key reads it).
func contains(src SourceSpec, ref flagsource.Ref) bool {
	if ref.Connection != src.Connection {
		return false
	}

	if src.Key != "" {
		return src.Key == ref.Key
	}

	return strings.HasPrefix(ref.Key, src.Prefix) && !strings.HasPrefix(path.Base(ref.Key), ".")
}

// discover lists the sources and picks the flag set files. A source whose listing fails is incomplete in this pass: its
// flag set files are left as they are, and the other sources go on. Only a cancelled context fails the pass, and so
// does a pass where nothing at all could be listed.
func (s *lane) discover(ctx context.Context, sources, all []SourceSpec, lists *listCache) (*discovery, error) {
	found := &discovery{}

	for _, src := range sources {
		if src.Key != "" {
			// a source that cannot be listed names its flag set file: nothing to list, the read is conditional
			ref := flagsource.Ref{Connection: src.Connection, Key: src.Key}
			mine, other := s.split(src, all, []want{{
				kind: flagsource.KindSetFile, limit: s.cfg.MaxSetFileBytes, ref: ref, rank: rankOf(all, ref),
				scope: flagsource.Scope{Connection: src.Connection, Key: src.Key}, named: true,
			}})
			found.wants = append(found.wants, mine...)
			found.named = append(found.named, refsOf(other)...)

			continue
		}

		got := s.list(ctx, lists, src.Connection, src.Prefix, listFactor*s.cfg.MaxObjects)
		if got.err != nil {
			if ctx.Err() != nil {
				return nil, fmt.Errorf("pass interrupted: %w", ctx.Err())
			}

			found.incomplete = append(found.incomplete, incompleteOf(src, got.err))

			continue
		}

		wants, skipped := s.pickSetFiles(src, all, got.entries)

		if len(wants) > s.cfg.MaxObjects {
			// here too, as a pass with no source left fails before [lane.passTrouble]
			s.otherFailed.Store(true)

			found.incomplete = append(found.incomplete, flagsource.Incomplete{
				Scope:  flagsource.Scope{Connection: src.Connection, Prefix: src.Prefix},
				Reason: flagsource.ReasonOverBudget,
				Detail: fmt.Sprintf("%d flag set files, the limit is %d", len(wants), s.cfg.MaxObjects),
			})

			continue
		}

		mine, other := s.split(src, all, wants)
		found.wants = append(found.wants, mine...)
		found.listed = append(found.listed, refsOf(other)...)
		found.ignored = append(found.ignored, skipped...)
	}

	var def []want

	if s.usesDefault() {
		var err error

		def, err = s.defaultWant()
		if err != nil {
			return nil, err
		}
	}

	if len(sources) > 0 && len(found.incomplete) == len(sources) && def == nil {
		return nil, fmt.Errorf("%w: %s", ErrPass, strings.Join(troubleOf(found.incomplete), "; "))
	}

	found.wants = append(found.wants, def...)

	return found, nil
}

// pickSetFiles turns the keys of a listing of a source into the flag set files to read, and the keys that are none.
func (s *lane) pickSetFiles(
	src SourceSpec, sources []SourceSpec, entries []objectstore.ListEntry,
) ([]want, []string) {
	var (
		wants   []want
		ignored []string
	)

	for _, item := range entries {
		_, ok := flagsource.FormatOf(item.Key, flagsource.KindSetFile)
		if !ok || strings.HasSuffix(item.Key, "/") || strings.HasPrefix(path.Base(item.Key), ".") {
			ignored = append(ignored, item.Key)

			continue
		}

		ref := flagsource.Ref{Connection: src.Connection, Key: item.Key}
		wants = append(wants, want{
			kind: flagsource.KindSetFile, marker: item.Marker, size: item.Size, limit: s.cfg.MaxSetFileBytes,
			modified: item.Modified, ref: ref, rank: rankOf(sources, ref),
			scope: flagsource.Scope{Connection: src.Connection, Prefix: src.Prefix},
		})
	}

	return wants, ignored
}

// incompleteOf is the place of a source that could not be listed, with the closed reason and the bounded detail.
func incompleteOf(src SourceSpec, err error) flagsource.Incomplete {
	reason := flagsource.ReasonUnavailable

	fetch, isFetch := errors.AsType[*objectstore.FetchError](err)

	switch {
	case errors.Is(err, ErrTooManyKeys), errors.Is(err, errCannotList):
		reason = flagsource.ReasonUnresolved
	case isFetch && !fetch.Retryable:
		reason = flagsource.ReasonRefused
	}

	return flagsource.Incomplete{
		Scope: flagsource.Scope{Connection: src.Connection, Prefix: src.Prefix}, Reason: reason, Detail: describe(err),
	}
}

// defaultWant is the flag set of the `flags` section of the bootstrap file, when there is one: it is a flag set file
// whose content is the section, so nothing is read from a store for it, and its flag files are listed and read like the
// ones of any other.
func (s *lane) defaultWant() ([]want, error) {
	s.mu.Lock()
	def, rev := s.def, s.defRev
	s.mu.Unlock()

	if def == nil {
		return nil, nil
	}

	// the members are in the order of the keys of the sorted map that this document replaced: the bytes (and the
	// marker of the document) stay as they were
	doc := struct {
		APIKeys  any `json:"apiKeys"`
		Flags    any `json:"flags"`
		Name     any `json:"name"`
		Segments any `json:"segments"`
	}{APIKeys: def.APIKeys, Flags: def.Flags, Name: def.Name, Segments: def.Segments}

	// JSON is YAML, and a string in it is always quoted: a YAML encoder writes a string that starts with a tab or a blank
	// line as a block scalar that the reader refuses or changes
	body, err := jsonkit.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("%w: the flags section of the bootstrap file: %w", ErrPass, err)
	}

	body = escapeUnreadable(body)

	return []want{{
		kind: flagsource.KindSetFile, ref: flagsource.BootstrapRef(),
		scope:  flagsource.Scope{Connection: flagsource.BootstrapConnection},
		marker: "bootstrap-" + strconv.FormatUint(rev, 10),
		size:   int64(len(body)), limit: int64(len(body)), preset: body,
	}}, nil
}

// keepNamed holds a flag set file that its source names by its key and that was sent before: a server that now answers
// not found or refused (a deploy, a proxy that blinks) is a problem of the moment, like a 5xx, so what was served stays
// and the file is read again at the next pass. Only the operator removes the file, by removing its key from the sources
// (see [Source.gone]). A flag set file that was never sent is not there yet: the entry is as it was read.
func (s *lane) keepNamed(w *want, ent *entry) *entry {
	if !w.named || ent == nil || ent.problem == nil {
		return ent
	}

	if !s.sentBefore(w.ref) {
		return ent
	}

	if !ent.missing && ent.problem.reason != flagsource.ReasonRefused {
		return ent
	}

	return &entry{
		problem:   problemf(flagsource.ReasonUnavailable, "%s; the last version is kept", ent.problem.msg),
		transient: true,
	}
}

// units turns the flag set files into units and resolves their locations. A failure of a file is the problem of its
// unit; only a failed listing of a source or of a store that is down is the failure of the pass. A flag set file that
// was never served and cannot be read now is a unit with a problem like any other: it serves nothing, its flag set is
// unknown to clients until a later pass reads it, and the other flag sets of its source are served as their own files
// load.
func (s *lane) units(
	ctx context.Context, wants []want, entries map[string]*entry, lists *listCache,
) ([]*unit, error) {
	var units []*unit

	seen := map[string]struct{}{}

	for i := range wants {
		key := wants[i].cacheKey()
		ent := s.keepNamed(&wants[i], entries[key])

		if wants[i].named && ent.missing {
			// a flag set file that its source names and the server never had: not there yet, so no unit
			continue
		}

		if _, dup := seen[key]; dup {
			continue
		}

		seen[key] = struct{}{}

		unt := &unit{
			ref: wants[i].ref, marker: wants[i].marker, ent: ent, modified: wants[i].modified, rank: wants[i].rank,
			scope: wants[i].scope,
		}
		units = append(units, unt)

		if wants[i].named && ent.problem == nil {
			// a flag set file that no listing dated says it with the read
			unt.modified = ent.modified
		}

		if ent.problem != nil {
			unt.problem = ent.problem

			continue
		}

		unt.marker = cmp.Or(unt.marker, ent.etag)

		file, err := ent.setFile()
		if err != nil {
			// the consumer decodes the file too and reports the problem; the source has nothing to resolve
			continue
		}

		unt.file = file
	}

	err := s.resolveFiles(ctx, units, lists)
	if err != nil {
		return nil, err
	}

	return units, nil
}

// resolveFiles resolves the entries of every decoded flag set file. It looks twice: the first time it only notes the
// flag files that no listing covers (prefix entries are listed as they come, once), then asks the store about them
// folder by folder ([Source.prefetch]), and the second time it resolves every file with those answers.
func (s *lane) resolveFiles(ctx context.Context, units []*unit, lists *listCache) error {
	lists.collect = wanted{}

	for _, unt := range units {
		if unt.file == nil || unt.problem != nil {
			continue
		}

		// a scratch unit: the first look changes nothing of the real one
		err := s.resolveAll(ctx, &unit{ref: unt.ref, marker: unt.marker, file: unt.file}, lists)
		if err != nil {
			return err
		}
	}

	keys := lists.collect
	lists.collect = nil

	s.prefetch(ctx, lists, keys)

	for _, unt := range units {
		if unt.file == nil || unt.problem != nil {
			continue
		}

		err := s.resolveAll(ctx, unt, lists)
		if err != nil {
			return err
		}
	}

	return nil
}

// resolveAll resolves the entries of a flag set file.
func (s *lane) resolveAll(ctx context.Context, unt *unit, lists *listCache) error {
	file := unt.file

	switch {
	case len(file.Flags)+len(file.Segments) > MaxEntries:
		unt.failf("the file lists more than %d flag files and segments files", MaxEntries)

		return nil
	case prefixEntries(file) > MaxPrefixEntries:
		unt.failf("the file has more than %d prefix entries", MaxPrefixEntries)

		return nil
	}

	for _, group := range []struct {
		kind    string
		fkind   flagsource.FileKind
		entries []flagsource.Entry
	}{
		{flagspec.KindFlags, flagsource.FileFlags, file.Flags},
		{flagspec.KindSegments, flagsource.FileSegments, file.Segments},
	} {
		for _, loc := range group.entries {
			found, err := s.resolveLoc(ctx, unt, &loc, group.kind, lists)
			if err != nil {
				return err
			}

			if unt.problem != nil {
				return nil
			}

			for i := range found {
				found[i].kind = group.fkind
			}

			unt.files = append(unt.files, found...)
		}
	}

	return nil
}

// prefixEntries counts the entries of a flag set file that name a prefix.
func prefixEntries(file *flagsource.SetFile) int {
	count := 0

	for _, loc := range slices.Concat(file.Flags, file.Segments) {
		if loc.Prefix != "" {
			count++
		}
	}

	return count
}

// keyProblem says why a key or a prefix of a flag set file cannot be asked of a store: it is refused here, as a
// problem of the file, so that the store never has to refuse it (and fail the pass) for what one file asked.
func keyProblem(text string) string {
	switch {
	case strings.HasPrefix(text, "/"):
		return "a key or prefix must not start with a slash"
	case len(text) > MaxKeyBytes:
		return "a key or prefix is longer than 1024 bytes"
	case strings.ContainsRune(text, 0) || strings.Contains(text, "//"):
		return "a key or prefix must not hold a NUL byte or an empty element"
	}

	for element := range strings.SplitSeq(text, "/") {
		if element == ".." || element == "." {
			return "a key or prefix must not hold a . or .. element"
		}
	}

	return ""
}

// resolveLoc resolves one entry. A problem of the entry is recorded on the unit; only a failed store is an error.
func (s *lane) resolveLoc(
	ctx context.Context, unt *unit, loc *flagsource.Entry, kind string, lists *listCache,
) ([]located, error) {
	connection := cmp.Or(loc.Connection, unt.ref.Connection)

	backend, known := s.backends[connection]

	switch {
	case !known:
		unt.failf(
			"%s: the connection %s is not one of the connections of the bootstrap file",
			kind,
			flagsource.Shown(connection),
		)
	case (loc.Key == "") == (loc.Prefix == ""):
		unt.failf("%s: each entry sets exactly one of key and prefix", kind)
	case keyProblem(loc.Key+loc.Prefix) != "":
		unt.failf("%s: %s", kind, keyProblem(loc.Key+loc.Prefix))
	case loc.Key != "":
		if _, ok := flagsource.FormatOf(loc.Key, kind); !ok {
			unt.failf("%s: the extension of the key %s is not .yaml, .yml, .json (.toml for flags)", kind,
				flagsource.Shown(loc.Key))

			return nil, nil
		}

		return []located{s.locate(ctx, lists, unt, connection, loc.Key, kind)}, nil
	case backend.Lister == nil:
		unt.failf("%s: the connection %s cannot list a prefix", kind, flagsource.Shown(connection))
	default:
		return s.resolvePrefix(ctx, unt, connection, loc.Prefix, kind, lists)
	}

	return nil, nil
}

// locate is the place of a flag file that a flag set file names by its key: what a listing of the pass says of it. A
// key // that a listing of a source covers is looked up in it; any other is asked for alone.
func (s *lane) locate(
	ctx context.Context, lists *listCache, unt *unit, connection, key, kind string,
) located {
	loc := located{ref: flagsource.Ref{Connection: connection, Key: key}, explicit: true}

	if lists.collect != nil {
		lists.named[connection+"\x00"+folderOf(key)] = struct{}{}
	}

	covered, item := lists.lookup(connection, key)
	if !covered {
		if s.backedOff(unt, connection, key, kind) {
			// a key that was missing is not looked for again yet: no request at all
			loc.absent = true

			return loc
		}

		if lists.collect != nil {
			// the first look at the flag set files: note the key, the answer comes with the folder of the key
			lists.collect.add(connection, key)

			return loc
		}

		s.probe(ctx, lists, connection, key)

		covered, item = lists.single(connection, key)
		loc.probed = true
	}

	switch {
	case !covered:
		loc.probed = false
	case item == nil:
		loc.absent = true
	default:
		loc.marker, loc.size, loc.modified = item.Marker, item.Size, item.Modified
	}

	return loc
}

// backedOff tells that a flag file that was missing is not asked for again yet.
func (s *lane) backedOff(unt *unit, connection, key, kind string) bool {
	w := want{kind: kind, ref: flagsource.Ref{Connection: connection, Key: key}}
	prev, ok := s.misses[w.cacheKey()]

	return ok && unt.marker != "" && prev.marker == unt.marker && s.roundNo < prev.retryAt
}

// failPrefix makes the failure of the listing of a prefix a problem of the flag set file that names it. Only a failure
// that is no answer of the store (a cancelled context, say) is returned, and fails the pass.
func failPrefix(unt *unit, kind string, err error, where string) error {
	fetch, isFetch := errors.AsType[*objectstore.FetchError](err)

	switch {
	case errors.Is(err, ratelimit.ErrRateLimited):
		unt.failf("%s: %s", kind, urlredact.ErrorText(err))
	case errors.Is(err, ErrTooManyKeys):
		unt.failf("%s: a prefix holds more than %d keys", kind, MaxEntries)
	case isFetch && !fetch.Retryable:
		unt.failf("%s: the store refuses to list a prefix (%s)", kind, fetch.Reason)
	case isFetch:
		unt.failf("%s: the store cannot list a prefix now (%s)", kind, fetch.Reason)
	default:
		return fmt.Errorf("%w: list %s: %s", ErrPass, where, describe(err))
	}

	return nil
}

// resolvePrefix lists the flag files below a prefix of a flag set file. The prefix is a directory: a slash ends it, as
// for the prefix of a source. The markers and sizes of the listing go with the files, so an unchanged file costs no
// read. A prefix that holds too many keys or that the store refuses to list is a problem of this flag set file only.
func (s *lane) resolvePrefix(
	ctx context.Context, unt *unit, connection, prefix, kind string, lists *listCache,
) ([]located, error) {
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}

	got := s.list(ctx, lists, connection, prefix, MaxEntries+1)

	if got.err != nil {
		return nil, failPrefix(unt, kind, got.err, connection+"/"+prefix)
	}

	// the cap counts the keys of the listing, not only the ones that are flag files
	if len(got.entries) > MaxEntries {
		unt.failf("%s: a prefix holds more than %d keys", kind, MaxEntries)

		return nil, nil
	}

	var refs []located

	for _, item := range got.entries {
		if _, ok := flagsource.FormatOf(item.Key, kind); !ok || strings.HasPrefix(path.Base(item.Key), ".") {
			continue
		}

		refs = append(refs, located{
			ref: flagsource.Ref{Connection: connection, Key: item.Key}, marker: item.Marker, size: item.Size,
			modified: item.Modified,
		})
	}

	if len(refs) > MaxEntries {
		unt.failf("%s: the prefix matches more than %d files", kind, MaxEntries)

		return nil, nil
	}

	return refs, nil
}

func (s *lane) fileWants(units []*unit) []want {
	var wants []want

	keyedOnly := keyedOnlyOf(units)

	for _, unt := range units {
		if unt.problem != nil {
			continue
		}

		for _, loc := range unt.files {
			wnt := want{
				kind: string(loc.kind), ref: loc.ref, marker: loc.marker, modified: loc.modified, size: loc.size,
				limit: s.cfg.MaxObjectBytes, absent: loc.absent, probed: loc.probed, scope: unt.scope,
			}
			wnt.keyedOnly = keyedOnly[wnt.cacheKey()]

			if prev, ok := s.misses[wnt.cacheKey()]; ok && loc.explicit && unt.marker != "" &&
				prev.marker == unt.marker && s.roundNo < prev.retryAt {
				wnt.skipMiss = true
			}

			wants = append(wants, wnt)
		}
	}

	return wants
}

// keyedOnlyOf tells, for each object that a unit names, whether every flag set file that names it has API keys.
func keyedOnlyOf(units []*unit) map[string]bool {
	out := map[string]bool{}

	for _, unt := range units {
		if unt.problem != nil {
			continue
		}

		set, err := unt.ent.setFile()
		keyed := err == nil && len(set.APIKeys) > 0

		for _, loc := range unt.files {
			wnt := want{kind: string(loc.kind), ref: loc.ref}
			key := wnt.cacheKey()

			if was, named := out[key]; !named || was {
				out[key] = keyed
			}
		}
	}

	return out
}

// noteMisses remembers the flag files this pass found missing, and forgets the ones that are there now or are no
// longer named.
func (s *lane) noteMisses(units []*unit, entries map[string]*entry) {
	next := map[string]miss{}

	for _, unt := range units {
		for _, loc := range unt.files {
			wnt := want{kind: string(loc.kind), ref: loc.ref}
			key := wnt.cacheKey()

			if loc.explicit && unt.marker != "" && entries[key] != nil {
				s.noteMiss(next, key, unt.marker, entries[key])
			}
		}
	}

	s.misses = next
}

// noteMiss carries or renews the record of one flag file that a flag set file with this marker names.
func (s *lane) noteMiss(next map[string]miss, key, marker string, ent *entry) {
	prev, had := s.misses[key]

	switch {
	case !ent.missing:
	case ent.skipped && had:
		next[key] = prev
	case !ent.skipped:
		interval := uint64(firstMissSkip)
		if had && prev.marker == marker {
			interval = min(prev.interval*missGrowth, maxMissSkip)
		}

		next[key] = miss{marker: marker, retryAt: s.roundNo + interval, interval: interval}
	}
}

// split divides the flag set files that a source found: the ones it owns, and the others. A flag set file that two
// sources contain belongs to the earlier one (its rank), and only the lane of that source reads and sends it. The one
// pass of [Source.Poll] looks at every source and owns them all.
func (s *lane) split(src SourceSpec, all []SourceSpec, wants []want) ([]want, []want) {
	if s.whole {
		return wants, nil
	}

	rank := slices.Index(all, src) + 1

	var mine, other []want

	for idx := range wants {
		if wants[idx].rank == rank {
			mine = append(mine, wants[idx])
		} else {
			other = append(other, wants[idx])
		}
	}

	return mine, other
}

func refsOf(wants []want) []flagsource.Ref {
	out := make([]flagsource.Ref, 0, len(wants))
	for i := range wants {
		out = append(out, wants[i].ref)
	}

	return out
}

// keep makes the cache of the lane what this pass used, and the floors the dates of the bytes that it applied. A pass
// that the limit cut (cut) also keeps what the lane held that the pass did not use.
func (s *lane) keep(setEntries, fileEntries map[string]*entry, cut bool) {
	next := map[string]*entry{}
	floors := map[string]time.Time{}

	for _, entries := range []map[string]*entry{setEntries, fileEntries} {
		for key, ent := range entries {
			switch {
			case !ent.transient:
				next[key] = ent

				if !ent.modified.IsZero() {
					floors[key] = ent.modified
				}
			case !ent.missing && !s.floors[key].IsZero():
				// a problem of this pass (a refused older read, a store that failed): the date of the bytes the lane
				// applied before stays the floor of the next read
				floors[key] = s.floors[key]
			}
		}
	}

	if cut {
		s.holdUnused(next, floors)
	}

	s.cache, s.floors = next, floors

	s.forgetLate()
}

// holdUnused keeps what the lane held that a pass that the limit cut did not use: it may not have asked for every file,
// or its read was refused. It stays until a pass that was not cut. Every use of an entry checks it against the listing,
// so a held entry that is out of date is read again, not served.
func (s *lane) holdUnused(next map[string]*entry, floors map[string]time.Time) {
	for key, ent := range s.cache {
		if _, kept := next[key]; kept {
			continue
		}

		next[key] = ent

		if floor, known := s.floors[key]; known {
			floors[key] = floor
		}
	}
}

// noteTouched remembers the connections of the objects that the pass asks for (see [lane.reads]): what the last pass
// that began asked for is what a nudge must reach, also when that pass failed.
func (s *lane) noteTouched(lists ...[]want) {
	touched := map[string]struct{}{}

	for _, wants := range lists {
		for i := range wants {
			touched[wants[i].ref.Connection] = struct{}{}
		}
	}

	s.mu.Lock()
	s.touched = touched
	s.mu.Unlock()
}

// escapeUnreadable writes the characters that the JSON encoder leaves as they are and the YAML reader refuses or
// changes (DEL, the C1 controls, NEL is read as a space, and the two last non-characters) as \u escapes, which both
// read.
func escapeUnreadable(body []byte) []byte {
	var out bytes.Buffer

	for _, char := range string(body) {
		if char == 0x7f || (char >= 0x80 && char <= 0x9f) || char == 0xfffe || char == 0xffff {
			fmt.Fprintf(&out, `\u%04x`, char)

			continue
		}

		fmt.Fprintf(&out, "%c", char)
	}

	return out.Bytes()
}
