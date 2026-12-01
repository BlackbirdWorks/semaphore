package polling

import (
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
	"unicode"

	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
	"github.com/blackbirdworks/semaphore/internal/ratelimit"
)

// located is an object a flag set file names: where it is, and what the listing said of it when it came from one.
type located struct {
	kind   flagsource.FileKind
	ref    flagsource.Ref
	marker string
	size   int64
	// explicit tells that a flag set file named the key itself; absent, that a listing of the pass does not have it.
	explicit bool
	absent   bool
}

// unit is one flag set file of a pass.
type unit struct {
	problem *problem
	file    *flagsource.SetFile
	ent     *entry
	marker  string
	ref     flagsource.Ref
	files   []located
}

func (u *unit) failf(format string, args ...any) {
	if u.problem == nil {
		u.problem = problemf(flagsource.ReasonUnresolved, format, args...)
	}
}

// compute runs one pass and returns the events it found, ending with the event of the end of the pass. It changes
// nothing that the status shows; what it reads stays in the caches for the next pass.
func (s *Source) compute(ctx context.Context) ([]flagsource.Event, error) {
	s.mu.Lock()
	sources := slices.Clone(s.sources)
	s.mu.Unlock()

	s.misCount()

	lists := &listCache{memo: map[string]*listed{}}

	setWants, ignored, err := s.discover(ctx, sources, lists)
	if err != nil {
		return nil, err
	}

	bud := &budget{}

	setEntries, err := s.loadAll(ctx, setWants, bud)
	if err != nil {
		return nil, err
	}

	units, err := s.units(ctx, setWants, setEntries, lists)
	if err != nil {
		return nil, err
	}

	fileEntries, err := s.loadAll(ctx, s.fileWants(units), bud)
	if err != nil {
		return nil, err
	}

	s.noteMisses(units, fileEntries)

	events := s.events(units, fileEntries)

	// the cache keeps what this pass used
	next := map[string]*entry{}

	for _, entries := range []map[string]*entry{setEntries, fileEntries} {
		for key, ent := range entries {
			if !ent.transient {
				next[key] = ent
			}
		}
	}

	s.cache = next

	present := make([]flagsource.Ref, 0, len(units))
	for _, unt := range units {
		present = append(present, unt.ref)
	}

	events = append(events, s.gone(present)...)

	event := flagsource.Event{Kind: flagsource.KindPass, Present: sortedRefs(present), IgnoredCount: len(ignored)}
	event.Ignored = ignored[:min(len(ignored), flagsource.MaxIgnored)]

	return append(events, event), nil
}

// misCount advances the number of the pass for the backoff of missing files (the number of the events is the one of
// the delivered passes).
func (s *Source) misCount() { s.roundNo++ }

// gone returns the events of the flag set files that were sent before and are not there now, and forgets them.
func (s *Source) gone(present []flagsource.Ref) []flagsource.Event {
	here := make(map[flagsource.Ref]struct{}, len(present))
	for _, ref := range present {
		here[ref] = struct{}{}
	}

	var out []flagsource.Event

	for ref := range s.sent {
		if _, ok := here[ref]; ok {
			continue
		}

		delete(s.sent, ref)

		out = append(out, flagsource.Event{Kind: flagsource.KindGone, Set: ref})
	}

	slices.SortFunc(out, func(a, b flagsource.Event) int { return strings.Compare(a.Set.String(), b.Set.String()) })

	return out
}

// events builds the events of the units, in the order of their keys, and records what was sent. An event is sent only
// when its flag set file is not as the last one sent said.
func (s *Source) events(units []*unit, files map[string]*entry) []flagsource.Event {
	slices.SortFunc(units, func(a, b *unit) int { return strings.Compare(a.ref.String(), b.ref.String()) })

	var out []flagsource.Event

	for _, unt := range units {
		event, sig := eventOf(unt, files)

		if prev, had := s.sent[unt.ref]; had && prev == sig {
			continue
		}

		s.sent[unt.ref] = sig

		out = append(out, event)
	}

	return out
}

func eventOf(unt *unit, files map[string]*entry) (flagsource.Event, string) {
	if unt.problem != nil {
		event := flagsource.Event{
			Kind: flagsource.KindUnreadable, Set: unt.ref, Marker: unt.marker, Reason: unt.problem.reason,
			Detail: unt.problem.msg,
		}

		return event, signature("u", unt.marker, string(event.Reason), event.Detail)
	}

	event := flagsource.Event{Kind: flagsource.KindSet, Set: unt.ref, Marker: unt.marker, Bytes: unt.ent.body}
	parts := []string{"s", unt.marker}

	for _, loc := range unt.files {
		w := want{kind: string(loc.kind), ref: loc.ref}
		ent := files[w.cacheKey()]

		if ent.problem != nil {
			problemEv := flagsource.Event{
				Kind: flagsource.KindUnreadable, Set: unt.ref, Marker: unt.marker, Reason: ent.problem.reason,
				Detail: fmt.Sprintf("%s %s: %s", loc.kind, loc.ref, ent.problem.msg),
			}

			return problemEv, signature("u", unt.marker, string(problemEv.Reason), problemEv.Detail)
		}

		event.Files = append(
			event.Files,
			flagsource.File{Ref: loc.ref, Kind: loc.kind, Marker: ent.marker(), Bytes: ent.body},
		)
		parts = append(parts, loc.ref.String(), ent.marker(), strconv.Itoa(len(ent.body)))
	}

	return event, signature(parts...)
}

// discover lists the sources and picks the flag set files. Only the listing of a source fails the pass.
func (s *Source) discover(ctx context.Context, sources []SourceSpec, lists *listCache) ([]want, []string, error) {
	var (
		wants   []want
		ignored []string
	)

	for _, src := range sources {
		got := s.list(ctx, lists, src.Connection, src.Prefix, listFactor*s.cfg.MaxObjects)
		if got.err != nil {
			return nil, nil, fmt.Errorf("%w: list %s/%s: %s", ErrPass, src.Connection, src.Prefix, describe(got.err))
		}

		for _, item := range got.entries {
			_, ok := flagsource.FormatOf(item.Key, flagsource.KindSetFile)
			if !ok || strings.HasSuffix(item.Key, "/") || strings.HasPrefix(path.Base(item.Key), ".") {
				ignored = append(ignored, item.Key)

				continue
			}

			wants = append(wants, want{
				kind: flagsource.KindSetFile, marker: item.Marker, size: item.Size, limit: s.cfg.MaxSetFileBytes,
				ref: flagsource.Ref{Connection: src.Connection, Key: item.Key},
			})
		}
	}

	def, err := s.defaultWant()
	if err != nil {
		return nil, nil, err
	}

	wants = append(wants, def...)

	if len(wants) > s.cfg.MaxObjects {
		return nil, nil, fmt.Errorf("%w: %d flag set files, the limit is %d", ErrPass, len(wants), s.cfg.MaxObjects)
	}

	return wants, ignored, nil
}

// defaultWant is the flag set of the `flags` section of the bootstrap file, when there is one: it is a flag set file
// whose content is the section, so nothing is read from a store for it, and its flag files are listed and read like the
// ones of any other.
func (s *Source) defaultWant() ([]want, error) {
	s.mu.Lock()
	def := s.def
	s.mu.Unlock()

	if def == nil {
		return nil, nil
	}

	doc := map[string]any{"name": def.Name, "apiKeys": def.APIKeys, "flags": def.Flags, "segments": def.Segments}

	body, err := yaml.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("%w: the flags section of the bootstrap file: %w", ErrPass, err)
	}

	sum := sha256.Sum256(body)

	return []want{{
		kind: flagsource.KindSetFile, ref: flagsource.BootstrapRef(), marker: hex.EncodeToString(sum[:]),
		size: int64(len(body)), limit: int64(len(body)), preset: body,
	}}, nil
}

// units turns the flag set files into units and resolves their locations. A failure of a file is the problem of its
// unit; only a failed listing of a source or of a store that is down is the failure of the pass.
func (s *Source) units(
	ctx context.Context, wants []want, entries map[string]*entry, lists *listCache,
) ([]*unit, error) {
	var units []*unit

	seen := map[string]struct{}{}

	for i := range wants {
		key := wants[i].cacheKey()
		if _, dup := seen[key]; dup {
			continue
		}

		seen[key] = struct{}{}

		ent := entries[key]
		unt := &unit{ref: wants[i].ref, marker: wants[i].marker, ent: ent}
		units = append(units, unt)

		if ent.problem != nil {
			unt.problem = ent.problem

			continue
		}

		unt.marker = cmp.Or(unt.marker, ent.etag)

		file, err := flagsource.DecodeSetFile(ent.body)
		if err != nil {
			// the consumer decodes the file too and reports the problem; the source has nothing to resolve
			continue
		}

		unt.file = file

		err = s.resolveAll(ctx, unt, lists)
		if err != nil {
			return nil, err
		}
	}

	return units, nil
}

// resolveAll resolves the entries of a flag set file.
func (s *Source) resolveAll(ctx context.Context, unt *unit, lists *listCache) error {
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
		{controlplane.KindFlags, flagsource.FileFlags, file.Flags},
		{controlplane.KindSegments, flagsource.FileSegments, file.Segments},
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

// shown is a text of a flag set file as an error may repeat it: control characters gone, cut short, quoted.
func shown(text string) string {
	clean := strings.Map(func(r rune) rune {
		if unicode.IsControl(r) || !unicode.IsPrint(r) {
			return -1
		}

		return r
	}, text)

	runes := []rune(clean)
	if len(runes) > maxShown {
		return strconv.Quote(string(runes[:maxShown])) + "..."
	}

	return strconv.Quote(clean)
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
func (s *Source) resolveLoc(
	ctx context.Context, unt *unit, loc *flagsource.Entry, kind string, lists *listCache,
) ([]located, error) {
	connection := cmp.Or(loc.Connection, unt.ref.Connection)

	backend, known := s.backends[connection]

	switch {
	case !known:
		unt.failf("%s: the connection %s is not one of the connections of the bootstrap file", kind, shown(connection))
	case (loc.Key == "") == (loc.Prefix == ""):
		unt.failf("%s: each entry sets exactly one of key and prefix", kind)
	case keyProblem(loc.Key+loc.Prefix) != "":
		unt.failf("%s: %s", kind, keyProblem(loc.Key+loc.Prefix))
	case loc.Key != "":
		if _, ok := flagsource.FormatOf(loc.Key, kind); !ok {
			unt.failf("%s: the extension of the key %s is not .yaml, .yml, .json (.toml for flags)", kind,
				shown(loc.Key))

			return nil, nil
		}

		found, present := lists.has(connection, loc.Key)

		return []located{{
			ref: flagsource.Ref{Connection: connection, Key: loc.Key}, explicit: true, absent: found && !present,
		}}, nil
	case backend.Lister == nil:
		unt.failf("%s: the connection %s cannot list a prefix", kind, shown(connection))
	default:
		return s.resolvePrefix(ctx, unt, connection, loc.Prefix, kind, lists)
	}

	return nil, nil
}

// failPrefix makes the failure of the listing of a prefix a problem of the flag set file that names it. Only a failure
// that is no answer of the store (a cancelled context, say) is returned, and fails the pass.
func failPrefix(unt *unit, kind string, err error, where string) error {
	fetch, isFetch := errors.AsType[*manifestreader.FetchError](err)

	switch {
	case errors.Is(err, ratelimit.ErrRateLimited):
		unt.failf("%s: %s", kind, err.Error())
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
func (s *Source) resolvePrefix(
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
		})
	}

	if len(refs) > MaxEntries {
		unt.failf("%s: the prefix matches more than %d files", kind, MaxEntries)

		return nil, nil
	}

	return refs, nil
}

func (s *Source) fileWants(units []*unit) []want {
	var wants []want

	for _, unt := range units {
		if unt.problem != nil {
			continue
		}

		for _, loc := range unt.files {
			wnt := want{
				kind: string(loc.kind), ref: loc.ref, marker: loc.marker, size: loc.size, limit: s.cfg.MaxObjectBytes,
				absent: loc.absent,
			}

			if prev, ok := s.misses[wnt.cacheKey()]; ok && loc.explicit && unt.marker != "" &&
				prev.marker == unt.marker && s.roundNo < prev.retryAt {
				wnt.skipMiss = true
			}

			wants = append(wants, wnt)
		}
	}

	return wants
}

// noteMisses remembers the flag files this pass found missing, and forgets the ones that are there now or are no
// longer named.
func (s *Source) noteMisses(units []*unit, entries map[string]*entry) {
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
func (s *Source) noteMiss(next map[string]miss, key, marker string, ent *entry) {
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
