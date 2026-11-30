package directsource

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"

	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/controlplane/flagcheck"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// Defaults of [Config].
const (
	// DefaultConcurrency is the number of objects read at the same time.
	DefaultConcurrency = 8
	// maxProblems is the number of problems that a message lists before it counts the others.
	maxProblems = 20
	// versionsPerFile is the number of versions of a flag set file that a round may serve: the current and the last good.
	versionsPerFile = 2
	// maxEntries is the number of flag files and segments files one flag set file may name, and of files a prefix of a
	// flag set file may match.
	maxEntries = 1000
	// maxKeyBytes is the longest key a flag set file may name.
	maxKeyBytes = 1024
	// DefaultMaxSetFileBytes is the largest flag set file: they are small documents.
	DefaultMaxSetFileBytes = 1 << 20
	// maxLoggedIgnored is the number of ignored keys the log line shows.
	maxLoggedIgnored = 5
	// listFactor bounds the keys a prefix may hold, in multiples of the largest number of objects.
	listFactor = 2
)

// Backend is what a round needs from one connection of the bootstrap file. The connection layer builds it from the
// kind of the connection: a kind that cannot list a prefix has no Lister, so a source on it is refused when the
// spec is set, never found out by a type assertion.
type Backend struct {
	// Store reads one object.
	Store manifestreader.ObjectStore
	// Lister lists a prefix; nil when the kind cannot list.
	Lister manifestreader.Lister
	// ReadTwice makes the round read an object that changed twice and compare the two reads: a writer that is
	// still writing (a local file) changes the bytes between them. A remote store replaces an object atomically and
	// does not need it.
	ReadTwice bool
}

// Config configures a [Source].
type Config struct {
	// Backends are the connections the spec may name, by name.
	Backends map[string]Backend
	// Logger receives one line per distinct failure; nil discards.
	Logger *slog.Logger
	// Spec says what to read.
	Spec Spec
	// MaxObjects is the largest number of objects of a manifest (default controlplane.DefaultMaxObjects).
	MaxObjects int
	// MaxObjectBytes is the largest object (default controlplane.DefaultMaxObjectBytes).
	MaxObjectBytes int64
	// MaxTotalBytes is the largest sum of the distinct objects (default controlplane.DefaultMaxTotalBytes).
	MaxTotalBytes int64
	// MaxSetFileBytes is the largest flag set file (default [DefaultMaxSetFileBytes]).
	MaxSetFileBytes int64
	// Concurrency is the number of objects read at the same time (default [DefaultConcurrency]).
	Concurrency int
}

// Source computes the manifest. It is safe for concurrent use; the rounds are serialised.
type Source struct {
	// NoLifecycle: the source holds nothing to release. The stores of its backends belong to the relay core, which
	// releases them once (see [manifestreader.ReleaseStores]); the source must not close them a second time.
	manifestreader.NoLifecycle

	log      *slog.Logger
	backends map[string]Backend
	cache    map[string]*entry
	lastGood map[string]*variant
	// owner, keyOwner and pubOwner say which flag set file (by the name of its object) held a flag set name, an API key
	// and a flag key of the public flag sets in the generation that is served; a name, key or flag key that two files
	// claim stays with its owner, and with nobody when there is none.
	owner    map[string]string
	keyOwner map[string]string
	pubOwner map[string]string

	manifest   *controlplane.Manifest
	served     map[string]servedObject
	prevServed map[string]servedObject
	sum        string
	etag       string
	lastLogged string
	lastInval  string
	lastIgnore string
	spec       Spec
	cfg        Config

	stats Status
	gen   uint64

	// roundMu serialises the rounds and guards cache and lastGood.
	roundMu sync.Mutex

	// mu guards everything below.
	mu sync.Mutex
}

type servedObject struct {
	etag string
	body []byte
}

// entry is one object read: the bytes, what the validation said and the markers that tell when it changed.
type entry struct {
	err        error
	set        *setFile
	sum        controlplane.Checksum
	listMarker string
	etag       string
	body       []byte
	flagKeys   []string
	flags      int
	transient  bool
}

// want is one object a round has to know. size is the size the listing gave, zero when it is not known; limit is the
// largest size the object may have.
type want struct {
	kind   string
	format string
	marker string
	ref    FileRef
	size   int64
	limit  int64
}

// located is an object a flag set file names: where it is, and what the listing said of it when it came from one.
type located struct {
	ref    FileRef
	marker string
	size   int64
}

func (w *want) cacheKey() string { return w.kind + "\x00" + w.ref.Connection + "\x00" + w.ref.Key }

// fileLoc is an entry of the flags or segments list of a flag set file.
type fileLoc struct {
	Connection string `yaml:"connection"`
	Key        string `yaml:"key"`
	Prefix     string `yaml:"prefix"`
}

// setFile is the document of a flag set file.
type setFile struct {
	Name     string    `yaml:"name"`
	APIKeys  []string  `yaml:"apiKeys"`
	Flags    []fileLoc `yaml:"flags"`
	Segments []fileLoc `yaml:"segments"`
}

// New returns a source. It makes no request.
func New(cfg *Config) (*Source, error) {
	conf := *cfg
	conf.MaxObjects = cmp.Or(conf.MaxObjects, controlplane.DefaultMaxObjects)
	conf.MaxObjectBytes = cmp.Or(conf.MaxObjectBytes, controlplane.DefaultMaxObjectBytes)
	conf.MaxTotalBytes = cmp.Or(conf.MaxTotalBytes, controlplane.DefaultMaxTotalBytes)
	conf.MaxSetFileBytes = cmp.Or(conf.MaxSetFileBytes, DefaultMaxSetFileBytes)
	conf.Concurrency = cmp.Or(conf.Concurrency, DefaultConcurrency)

	spec, err := conf.Spec.normalize(conf.Backends)
	if err != nil {
		return nil, err
	}

	logger := conf.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}

	return &Source{
		cfg: conf, log: logger, backends: conf.Backends, spec: spec,
		cache: map[string]*entry{}, lastGood: map[string]*variant{}, owner: map[string]string{},
		keyOwner: map[string]string{}, pubOwner: map[string]string{},
		served: map[string]servedObject{},
	}, nil
}

// SetSpec replaces what the source reads. The next round uses it. A spec that names a connection the source does not
// have, or a source on a connection that cannot list, is refused and nothing changes.
func (s *Source) SetSpec(spec *Spec) error {
	next, err := spec.normalize(s.backends)
	if err != nil {
		return err
	}

	s.mu.Lock()
	s.spec = next
	s.mu.Unlock()

	return nil
}

// Restored is the state a restart brings back: the manifest the last run served and the objects it listed.
type Restored struct {
	// ETag is the ETag of the restored manifest.
	ETag string
	// Manifest is the restored manifest.
	Manifest []byte
	// Objects are the bytes of the restored objects.
	Objects [][]byte
}

// Seed tells the source what a restored state holds: the generation and content checksum, so that unchanged content
// keeps the generation and changed content goes above it, and who held each flag set name, API key and public flag key,
// so that a restart does not hand a name or a key to another file than the one that held it.
func (s *Source) Seed(restored *Restored) {
	manifest, _, err := controlplane.UnmarshalManifest(restored.Manifest)
	if err != nil || manifest.Channel != Channel {
		return
	}

	s.roundMu.Lock()
	defer s.roundMu.Unlock()

	s.mu.Lock()

	if s.gen > 0 {
		s.mu.Unlock()

		return
	}

	s.gen = manifest.Generation
	s.etag = restored.ETag
	s.sum = strings.Trim(restored.ETag, `"`)
	s.mu.Unlock()

	s.owner, s.keyOwner, s.pubOwner = ownersOf(manifest, restored.Objects)
}

// ownersOf reads who held each flag set name, API key and public flag key in a restored manifest: the object of the
// flag set document names the flag set file it came from.
func ownersOf(
	manifest *controlplane.Manifest,
	objects [][]byte,
) (map[string]string, map[string]string, map[string]string) {
	byChecksum := make(map[string][]byte, len(objects))
	for _, body := range objects {
		byChecksum[controlplane.ChecksumOf(body).Value] = body
	}

	flagKeys := map[string][]string{}

	for i := range manifest.Objects {
		obj := &manifest.Objects[i]
		if obj.Kind != controlplane.KindFlags {
			continue
		}

		flags, _, err := controlplane.UnmarshalFlags(byChecksum[obj.Checksum.Value], obj.Format)
		if err == nil {
			flagKeys[obj.Name] = slices.Sorted(maps.Keys(flags))
		}
	}

	owner, keyOwner, pubOwner := map[string]string{}, map[string]string{}, map[string]string{}

	for i := range manifest.Objects {
		obj := &manifest.Objects[i]
		if obj.Kind != controlplane.KindFlagSets {
			continue
		}

		doc, _, err := controlplane.UnmarshalFlagSet(byChecksum[obj.Checksum.Value])
		if err != nil {
			continue
		}

		for j := range doc.FlagSets {
			noteOwner(&doc.FlagSets[j], obj.Name, flagKeys, owner, keyOwner, pubOwner)
		}
	}

	return owner, keyOwner, pubOwner
}

// Get implements [manifestreader.ObjectStore] for the virtual connection: the manifest key runs a round, and any
// other key is an in-memory flag-set document.
func (s *Source) Get(ctx context.Context, req manifestreader.GetRequest) (manifestreader.Object, error) {
	if req.Key == ManifestKey {
		return s.getManifest(ctx, req)
	}

	return s.getServed(VirtualConnection, req)
}

// Wrap returns the store of connection name for the reader: it answers from the objects the last rounds read, and
// asks inner for any other key. Every changed object is therefore read once, by the round.
func (s *Source) Wrap(name string, inner manifestreader.ObjectStore) *Cached {
	return &Cached{src: s, name: name, inner: inner}
}

// Cached is the store of a connection for the reader, see [Source.Wrap].
//
// It embeds [manifestreader.NoLifecycle] on purpose: it wraps a store that the relay core owns and releases through
// [manifestreader.ReleaseStores], so forwarding Close or CloseIdleConnections would close the store a second time.
type Cached struct {
	manifestreader.NoLifecycle

	src   *Source
	inner manifestreader.ObjectStore
	name  string
}

var (
	_ manifestreader.ObjectStore = (*Source)(nil)
	_ manifestreader.ObjectStore = (*Cached)(nil)
)

// Get implements [manifestreader.ObjectStore].
func (w *Cached) Get(ctx context.Context, req manifestreader.GetRequest) (manifestreader.Object, error) {
	obj, err := w.src.getServed(w.name, req)
	if errors.Is(err, manifestreader.ErrNotFound) {
		inner, innerErr := w.inner.Get(ctx, req)
		if innerErr != nil {
			return manifestreader.Object{}, fmt.Errorf("get %s: %w", req.Key, innerErr)
		}

		return inner, nil
	}

	return obj, err
}

func servedKey(connection, key string) string { return connection + "\x00" + key }

func (s *Source) getServed(connection string, req manifestreader.GetRequest) (manifestreader.Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := servedKey(connection, req.Key)

	obj, ok := s.served[key]
	if !ok {
		obj, ok = s.prevServed[key]
	}

	switch {
	case !ok:
		return manifestreader.Object{}, manifestreader.ErrNotFound
	case req.ETag != "" && req.ETag == obj.etag:
		return manifestreader.Object{}, manifestreader.ErrNotModified
	case int64(len(obj.body)) > max(req.Limit, 0):
		return manifestreader.Object{}, manifestreader.ErrTooLarge
	}

	return manifestreader.Object{Bytes: obj.body, ETag: obj.etag}, nil
}

func (s *Source) getManifest(ctx context.Context, req manifestreader.GetRequest) (manifestreader.Object, error) {
	s.roundMu.Lock()
	defer s.roundMu.Unlock()

	res, err := s.compute(ctx)
	if err != nil {
		return s.failed(ctx, req, err)
	}

	s.mu.Lock()

	if res.sum != s.sum {
		s.gen++
		s.sum = res.sum
	}

	res.manifest.Generation = s.gen

	body, marshalErr := controlplane.MarshalManifest(res.manifest)
	if marshalErr != nil {
		s.mu.Unlock()

		return s.failed(ctx, req, fmt.Errorf("marshal manifest: %w", marshalErr))
	}

	s.etag = `"` + res.sum + `"`
	s.manifest = res.manifest
	s.prevServed, s.served = s.served, res.served
	s.stats = Status{
		Rounds: s.stats.Rounds + 1, Failures: s.stats.Failures, Generation: s.gen, ContentChecksum: res.sum,
		Objects: len(res.manifest.Objects), FlagSets: res.flagSets, Flags: res.flags, LastRound: clock.Now(),
		Invalid: res.invalid, Manifest: res.manifest,
	}
	recovered := s.lastLogged != ""
	s.lastLogged = ""
	etag, gen := s.etag, s.gen
	s.mu.Unlock()

	s.noteRound(ctx, res, recovered, gen)

	if req.ETag == etag {
		return manifestreader.Object{}, manifestreader.ErrNotModified
	}

	if int64(len(body)) > max(req.Limit, 0) {
		return manifestreader.Object{}, manifestreader.ErrTooLarge
	}

	return manifestreader.Object{Bytes: body, ETag: etag}, nil
}

// noteRound logs what changed since the last round, once per distinct state.
func (s *Source) noteRound(ctx context.Context, res *result, recovered bool, gen uint64) {
	sig := strconv.Itoa(len(res.ignored)) + ":" + strings.Join(res.ignored[:min(len(res.ignored), maxProblems)], ",")

	var inval strings.Builder

	for _, p := range res.invalid {
		inval.WriteString(p.File + ": " + p.Reason + "; ")
	}

	s.mu.Lock()
	ignoreChanged := sig != s.lastIgnore
	s.lastIgnore = sig
	invalChanged := inval.String() != s.lastInval
	s.lastInval = inval.String()
	s.mu.Unlock()

	if ignoreChanged && len(res.ignored) > 0 {
		s.log.LogAttrs(
			ctx,
			slog.LevelInfo,
			"direct source: objects that are not flag set files are ignored",
			slog.Int(
				"count",
				len(res.ignored),
			),
			slog.Any("first", res.ignored[:min(len(res.ignored), maxLoggedIgnored)]),
		)
	}

	if invalChanged {
		for _, p := range res.invalid {
			s.log.LogAttrs(ctx, slog.LevelWarn, "direct source: a flag set file is not usable",
				slog.String("file", p.File), slog.String("reason", p.Reason), slog.Bool("keptPrevious", p.KeptPrevious))
		}
	}

	if recovered {
		s.log.LogAttrs(ctx, slog.LevelInfo, "direct source recovered",
			slog.Uint64("generation", gen), slog.String("contentChecksum", res.sum))
	}
}

// failed records a failed round. The previous generation stays: when the reader already holds the content of the
// last good round, the answer is "not modified", so the reader does not back off and the next round is at the usual
// time; otherwise it is a retryable failure.
func (s *Source) failed(ctx context.Context, req manifestreader.GetRequest, err error) (manifestreader.Object, error) {
	fail := &manifestreader.FetchError{Err: err, Reason: manifestreader.ReasonError, Retryable: true}
	if ctx.Err() != nil {
		return manifestreader.Object{}, fail
	}

	msg := err.Error()

	s.mu.Lock()
	s.stats.Rounds++
	s.stats.Failures++
	s.stats.LastError, s.stats.LastErrorAt = msg, clock.Now()
	first := msg != s.lastLogged
	s.lastLogged = msg
	held, gen := s.etag, s.gen
	s.mu.Unlock()

	if first {
		s.log.LogAttrs(ctx, slog.LevelWarn, "direct source: the round failed, the previous generation stays",
			slog.Uint64("generation", gen), slog.String("error", msg))
	}

	if held != "" && req.ETag == held {
		return manifestreader.Object{}, manifestreader.ErrNotModified
	}

	return manifestreader.Object{}, fail
}

// result is what a successful round computed.
type result struct {
	manifest *controlplane.Manifest
	served   map[string]servedObject
	sum      string
	ignored  []string
	invalid  []Problem
	flagSets int
	flags    int
}

// builtObj is a manifest object with its bytes.
type builtObj struct {
	obj      controlplane.ManifestObject
	etag     string
	body     []byte
	flagKeys []string
	flags    int
}

// variant is one version of a flag set: what a round serves for one flag set file.
type variant struct {
	doc  *controlplane.FlagSetDocument
	name string
	// keys are the API keys; flagKeys are the flag keys the flag set defines, filled for a public flag set only.
	keys     []string
	flagKeys []string
	objs     []builtObj
}

// setUnit is one flag set file of a round.
type setUnit struct {
	err    error
	file   *setFile
	cur    *variant
	origin string
	name   string
	src    FileRef
	flags  []located
	segs   []located
}

func (unt *setUnit) failed() bool { return unt.err != nil }

func (unt *setUnit) failf(format string, args ...any) {
	if unt.err == nil {
		unt.err = &unusableError{msg: fmt.Sprintf(format, args...)}
	}
}

// unusableError is why a flag set file or an object cannot be served: a fact about the content, worded for the log.
type unusableError struct{ msg string }

func (e *unusableError) Error() string { return e.msg }

func unusable(format string, args ...any) error {
	return &unusableError{msg: fmt.Sprintf(format, args...)}
}

// compute runs one round. It changes nothing visible except the caches that serve the next round.
func (s *Source) compute(ctx context.Context) (*result, error) {
	s.mu.Lock()
	spec := s.spec
	s.mu.Unlock()

	lists := map[string][]manifestreader.ListEntry{}

	setWants, ignored, err := s.discover(ctx, &spec, lists)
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

	for _, unt := range units {
		if unt.err == nil {
			unt.cur, unt.err = variantOf(unt, fileEntries)
		}
	}

	res, err := s.choose(units, ignored)
	if err != nil {
		return nil, err
	}

	// the cache keeps what this round used
	next := map[string]*entry{}

	for _, entries := range []map[string]*entry{setEntries, fileEntries} {
		for key, ent := range entries {
			if !ent.transient {
				next[key] = ent
			}
		}
	}

	s.cache = next

	return res, nil
}

// list lists one prefix once per round.
func (s *Source) list(
	ctx context.Context, lists map[string][]manifestreader.ListEntry, connection, prefix string,
) ([]manifestreader.ListEntry, error) {
	memo := connection + "\x00" + prefix
	if found, ok := lists[memo]; ok {
		return found, nil
	}

	backend, ok := s.backends[connection]
	if !ok || backend.Lister == nil {
		return nil, fmt.Errorf("%w: connection %q cannot list", ErrRound, connection)
	}

	entries, err := backend.Lister.List(
		ctx,
		manifestreader.ListRequest{Prefix: prefix, Limit: listFactor * s.cfg.MaxObjects},
	)
	if err != nil {
		return nil, fmt.Errorf("%w: list %s/%s: %s", ErrRound, connection, prefix, describe(err))
	}

	lists[memo] = entries

	return entries, nil
}

// discover lists the sources and picks the flag set files.
func (s *Source) discover(
	ctx context.Context, spec *Spec, lists map[string][]manifestreader.ListEntry,
) ([]want, []string, error) {
	var (
		wants   []want
		ignored []string
	)

	for _, src := range spec.Sources {
		entries, err := s.list(ctx, lists, src.Connection, src.Prefix)
		if err != nil {
			return nil, nil, err
		}

		for _, item := range entries {
			format, ok := formatOf(item.Key, kindSetFile)
			if !ok || strings.HasSuffix(item.Key, "/") || strings.HasPrefix(path.Base(item.Key), ".") {
				ignored = append(ignored, item.Key)

				continue
			}

			wants = append(wants, want{
				kind: kindSetFile, format: format, marker: item.Marker, size: item.Size, limit: s.cfg.MaxSetFileBytes,
				ref: FileRef{Connection: src.Connection, Key: item.Key},
			})
		}
	}

	if len(wants) > s.cfg.MaxObjects {
		return nil, nil, fmt.Errorf("%w: %d flag set files, the limit is %d", ErrRound, len(wants), s.cfg.MaxObjects)
	}

	return wants, ignored, nil
}

// units turns the flag set files into units and resolves their locations. A failure of a file is the failure of its
// setUnit; only a failed list is the failure of the round.
func (s *Source) units(
	ctx context.Context, wants []want, entries map[string]*entry, lists map[string][]manifestreader.ListEntry,
) ([]*setUnit, error) {
	var units []*setUnit

	seen := map[string]struct{}{}

	for i := range wants {
		key := wants[i].cacheKey()
		if _, dup := seen[key]; dup {
			continue
		}

		seen[key] = struct{}{}

		unt := &setUnit{origin: wants[i].ref.Connection + "/" + wants[i].ref.Key, src: wants[i].ref}
		units = append(units, unt)

		ent := entries[key]
		if ent.err != nil {
			unt.err = ent.err

			continue
		}

		unt.file = ent.set
		unt.name = cmp.Or(ent.set.Name, strings.TrimSuffix(path.Base(unt.src.Key), path.Ext(unt.src.Key)))

		if !nameRE.MatchString(unt.name) {
			unt.failf("the flag set name %q does not match ^[a-z][a-z0-9-]{0,62}$", unt.name)

			continue
		}

		if len(unt.file.Flags)+len(unt.file.Segments) > maxEntries {
			unt.failf("the file lists more than %d flag files and segments files", maxEntries)

			continue
		}

		var err error

		unt.flags, err = s.resolve(ctx, unt, unt.file.Flags, controlplane.KindFlags, lists)
		if err != nil {
			return nil, err
		}

		unt.segs, err = s.resolve(ctx, unt, unt.file.Segments, controlplane.KindSegments, lists)
		if err != nil {
			return nil, err
		}
	}

	return units, nil
}

// resolve turns the entries of a flags or segments list into the objects they name. A prefix costs one list.
func (s *Source) resolve(
	ctx context.Context, unt *setUnit, locs []fileLoc, kind string, lists map[string][]manifestreader.ListEntry,
) ([]located, error) {
	var refs []located

	for _, loc := range locs {
		found, err := s.resolveLoc(ctx, unt, &loc, kind, lists)
		if err != nil {
			return nil, err
		}

		if unt.failed() {
			return nil, nil
		}

		refs = append(refs, found...)
	}

	return refs, nil
}

// keyProblem says why a key or a prefix of a flag set file cannot be asked of a store: it is refused here, as a
// problem of the file, so that the store never has to refuse it (and fail the round) for what one file asked.
func keyProblem(text string) string {
	switch {
	case strings.HasPrefix(text, "/"):
		return "a key or prefix must not start with a slash"
	case len(text) > maxKeyBytes:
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

// resolveLoc resolves one entry. A problem of the entry is recorded on the unit; only a failed list is an error.
func (s *Source) resolveLoc(
	ctx context.Context, unt *setUnit, loc *fileLoc, kind string, lists map[string][]manifestreader.ListEntry,
) ([]located, error) {
	connection := cmp.Or(loc.Connection, unt.src.Connection)

	_, known := s.backends[connection]

	switch {
	case !known:
		unt.failf("%s: the connection %q is not one of the connections of the bootstrap file", kind, connection)
	case (loc.Key == "") == (loc.Prefix == ""):
		unt.failf("%s: each entry sets exactly one of key and prefix", kind)
	case keyProblem(loc.Key+loc.Prefix) != "":
		unt.failf("%s: %s", kind, keyProblem(loc.Key+loc.Prefix))
	case loc.Key != "":
		if _, ok := formatOf(loc.Key, kind); !ok {
			unt.failf("%s: %s/%s: the extension is not .yaml, .yml, .json (.toml for flags)", kind, connection, loc.Key)

			return nil, nil
		}

		return []located{{ref: FileRef{Connection: connection, Key: loc.Key}}}, nil
	default:
		return s.resolvePrefix(ctx, unt, connection, loc.Prefix, kind, lists)
	}

	return nil, nil
}

// resolvePrefix lists the flag files below a prefix of a flag set file. The prefix is a directory: a slash ends it, as
// for the prefix of a source. The markers and sizes of the listing go with the files, so an unchanged file costs no
// read.
func (s *Source) resolvePrefix(
	ctx context.Context, unt *setUnit, connection, prefix, kind string, lists map[string][]manifestreader.ListEntry,
) ([]located, error) {
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}

	found, err := s.list(ctx, lists, connection, prefix)
	if err != nil {
		return nil, err
	}

	var refs []located

	for _, item := range found {
		if _, ok := formatOf(item.Key, kind); !ok || strings.HasPrefix(path.Base(item.Key), ".") {
			continue
		}

		refs = append(refs, located{
			ref: FileRef{Connection: connection, Key: item.Key}, marker: item.Marker, size: item.Size,
		})
	}

	if len(refs) > maxEntries {
		unt.failf("%s: the prefix matches more than %d files", kind, maxEntries)

		return nil, nil
	}

	return refs, nil
}

func (s *Source) fileWants(units []*setUnit) []want {
	var wants []want

	for _, unt := range units {
		if unt.err != nil {
			continue
		}

		for _, group := range []refGroup{
			{kind: controlplane.KindFlags, refs: unt.flags},
			{kind: controlplane.KindSegments, refs: unt.segs},
		} {
			for _, loc := range group.refs {
				format, _ := formatOf(loc.ref.Key, group.kind)
				wants = append(wants, want{
					kind: group.kind, format: format, ref: loc.ref, marker: loc.marker, size: loc.size,
					limit: s.cfg.MaxObjectBytes,
				})
			}
		}
	}

	return wants
}

// describe says what failed without repeating anything the store put in its error: the reason and the cause kind.
func describe(err error) string {
	switch {
	case errors.Is(err, manifestreader.ErrNotFound):
		return "not found"
	case errors.Is(err, manifestreader.ErrTooLarge):
		return "too large"
	case errors.Is(err, manifestreader.ErrTooManyKeys):
		return "too many keys under the prefix"
	}

	if fetch, ok := errors.AsType[*manifestreader.FetchError](err); ok {
		return fetch.Reason
	}

	return "failed"
}

// budget counts what a round has asked for, over its reads: the round stops as soon as a limit is passed, before the
// rest is read.
type budget struct {
	mu      sync.Mutex
	objects int
	bytes   int64
}

// take adds one object of size bytes and returns whether the limits still hold.
func (b *budget) take(size int64, maxObjects int, maxBytes int64) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.objects++
	b.bytes += size

	return b.objects <= maxObjects && b.bytes <= maxBytes
}

// loadRun is the state of one loadAll: what the readers found, and the first failure.
type loadRun struct {
	stopped  chan struct{}
	results  map[string]*entry
	firstErr error
	mu       sync.Mutex
	once     sync.Once
}

// fail records the first failure and tells the feeder to stop.
func (r *loadRun) fail(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.firstErr == nil {
		r.firstErr = err
	}

	r.once.Do(func() { close(r.stopped) })
}

func (r *loadRun) keep(key string, ent *entry) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.results[key] = ent
}

// readLoop reads the wants of the queue until it is closed.
func (s *Source) readLoop(ctx context.Context, queue <-chan *want, run *loadRun, bud *budget) {
	for w := range queue {
		ent, err := s.load(ctx, w, s.cache[w.cacheKey()])
		if err != nil {
			run.fail(fmt.Errorf("%w: read %s/%s: %s", ErrRound, w.ref.Connection, w.ref.Key, describe(err)))

			continue
		}

		if !bud.take(int64(len(ent.body)), s.cfg.MaxObjects, s.cfg.MaxTotalBytes) {
			run.fail(fmt.Errorf("%w: the objects pass the limit of %d objects or %d bytes", ErrRound,
				s.cfg.MaxObjects, s.cfg.MaxTotalBytes))
		}

		run.keep(w.cacheKey(), ent)
	}
}

// loadAll reads the objects of wants whose marker moved, with several readers, and keeps what it read for the next
// round, also when the round fails: the next round does not read it again. The result is by cache key; a content
// problem of an object is in its entry, a failure of the store or a passed limit is the error.
func (s *Source) loadAll(ctx context.Context, wants []want, bud *budget) (map[string]*entry, error) {
	run := &loadRun{stopped: make(chan struct{}), results: make(map[string]*entry, len(wants))}
	queue := make(chan *want)

	var wg sync.WaitGroup

	for range min(s.cfg.Concurrency, max(len(wants), 1)) {
		wg.Go(func() { s.readLoop(ctx, queue, run, bud) })
	}

	seen := map[string]struct{}{}

feed:
	for i := range wants {
		key := wants[i].cacheKey()
		if _, dup := seen[key]; dup {
			continue
		}

		seen[key] = struct{}{}

		select {
		case queue <- &wants[i]:
		case <-run.stopped:
			break feed
		case <-ctx.Done():
			break feed
		}
	}

	close(queue)
	wg.Wait()

	for key, ent := range run.results {
		if !ent.transient {
			s.cache[key] = ent
		}
	}

	if ctx.Err() != nil {
		return nil, fmt.Errorf("round interrupted: %w", ctx.Err())
	}

	return run.results, run.firstErr
}

// load reads one object when its marker moved and validates it. A missing, empty, refused, over-sized or unstable
// object is a content problem of the object (an entry that is not cached); a failure of the store itself is the error.
func (s *Source) load(ctx context.Context, w *want, old *entry) (*entry, error) {
	if old != nil && w.marker != "" && old.listMarker == w.marker {
		return old, nil
	}

	if w.size > w.limit {
		return &entry{err: unusable("the object is over %d bytes", w.limit), transient: true}, nil
	}

	backend := s.backends[w.ref.Connection]
	req := manifestreader.GetRequest{Key: w.ref.Key, Limit: w.limit}

	if old != nil {
		req.ETag = old.etag
	}

	obj, err := backend.Store.Get(ctx, req)

	switch {
	case errors.Is(err, manifestreader.ErrNotModified) && old != nil:
		kept := *old
		kept.listMarker = w.marker

		return &kept, nil
	case err != nil:
		return unreadable(err, w.limit)
	case len(obj.Bytes) == 0:
		return &entry{err: unusable("the object is empty"), transient: true}, nil
	}

	if backend.ReadTwice {
		again, readErr := backend.Store.Get(ctx, manifestreader.GetRequest{Key: w.ref.Key, Limit: w.limit})
		if readErr != nil {
			return unreadable(readErr, w.limit)
		}

		if !bytes.Equal(again.Bytes, obj.Bytes) {
			return &entry{err: unusable("the object changed while it was read"), transient: true}, nil
		}
	}

	ent := &entry{
		listMarker: w.marker, etag: obj.ETag, body: obj.Bytes, sum: controlplane.ChecksumOf(obj.Bytes),
	}
	ent.validate(w)

	return ent, nil
}

// unreadable maps the failure of a read. What a read fails for because of the object that one flag set file named (it
// is missing, too large, or the store refuses the key or the access) is a problem of that file; a failure that a retry
// can fix (the network, a 5xx, throttling) is the failure of the round.
func unreadable(err error, limit int64) (*entry, error) {
	switch {
	case errors.Is(err, manifestreader.ErrNotFound):
		return &entry{err: unusable("the object does not exist"), transient: true}, nil
	case errors.Is(err, manifestreader.ErrTooLarge):
		return &entry{err: unusable("the object is over %d bytes", limit), transient: true}, nil
	}

	fetch, ok := errors.AsType[*manifestreader.FetchError](err)
	if ok && !fetch.Retryable {
		return &entry{err: unusable("the store refuses the object (%s)", fetch.Reason), transient: true}, nil
	}

	return nil, fmt.Errorf("read: %w", err)
}

// validate runs what the publisher runs on one flag or segments document, or reads a flag set file. The error it keeps
// says what is wrong and where, never a value: a flag set file can name any object the relay can read.
func (e *entry) validate(w *want) {
	if w.kind == kindSetFile {
		e.set, e.err = decodeSetFile(e.body)

		return
	}

	probe := &controlplane.ManifestObject{Kind: w.kind, Format: w.format}

	_, _, err := controlplane.ValidateObject(probe, e.body)

	if err == nil && w.kind == controlplane.KindFlags && w.format != controlplane.FormatTOML {
		err = flagcheck.Check(e.body, w.format)
	}

	if err != nil {
		e.err = redact(err)

		return
	}

	if w.kind == controlplane.KindFlags && w.format != controlplane.FormatTOML {
		flags, _, decodeErr := controlplane.UnmarshalFlags(e.body, w.format)
		if decodeErr == nil {
			e.flags = len(flags)
			e.flagKeys = slices.Sorted(maps.Keys(flags))
		}
	}
}

// redact turns the error of a decoder or of a validation into text that holds no value and no name from the object:
// its class, and the line when the decoder gives one.
func redact(err error) error {
	if decode, ok := errors.AsType[*controlplane.DecodeError](err); ok {
		if decode.Line > 0 {
			return unusable("the object is not a valid document: decode error at line %d", decode.Line)
		}

		return unusable("the object is not a valid document: decode error")
	}

	if valid, ok := errors.AsType[*controlplane.ValidationError](err); ok {
		first := ""
		if len(valid.Problems) > 0 {
			first = ", first problem: " + string(valid.Problems[0].Code)
		}

		return unusable("the object is not valid: %d problems%s", len(valid.Problems), first)
	}

	if checked, ok := errors.AsType[*flagcheck.Error](err); ok {
		return unusable("the object is not valid: %d flags do not pass the flag check", len(checked.Problems))
	}

	return unusable("the object is not valid")
}

// lineRE finds the line a YAML error is about.
var lineRE = regexp.MustCompile(`line (\d+)`)

// decodeSetFile reads a flag set file strictly: one document, no unknown field. An error holds the line and the kind
// of the problem, never the text of the file.
func decodeSetFile(body []byte) (*setFile, error) {
	dec := yaml.NewDecoder(bytes.NewReader(body))
	dec.KnownFields(true)

	var file setFile

	err := dec.Decode(&file)
	if err != nil {
		return nil, unusable("not a flag set file: %s", yamlProblem(err))
	}

	var extra yaml.Node
	if dec.Decode(&extra) == nil {
		return nil, unusable("not a flag set file: more than one document")
	}

	return &file, nil
}

// yamlProblem is the kind and the first line of the problem of a YAML error, without any text of the document.
func yamlProblem(err error) string {
	text := err.Error()

	kind := "syntax error"

	switch {
	case strings.Contains(text, "not found in type"):
		kind = "unknown field"
	case strings.Contains(text, "cannot unmarshal"):
		kind = "wrong type"
	case errors.Is(err, io.EOF):
		return "the file is empty"
	}

	if match := lineRE.FindStringSubmatch(text); match != nil {
		return "line " + match[1] + ": " + kind
	}

	return kind
}

// refGroup is the objects of one kind that a flag set file names, and the list of the flag set that gets their names.
type refGroup struct {
	into *[]string
	kind string
	refs []located
}

// variantOf builds what the current content of a setUnit would serve, and validates it as the publisher does.
func variantOf(unt *setUnit, entries map[string]*entry) (*variant, error) {
	vari := &variant{name: unt.name, keys: slices.Clone(unt.file.APIKeys)}
	set := controlplane.FlagSet{Name: unt.name, APIKeys: slices.Clone(unt.file.APIKeys)}

	for _, group := range []refGroup{
		{kind: controlplane.KindFlags, refs: unt.flags, into: &set.Sources},
		{kind: controlplane.KindSegments, refs: unt.segs, into: &set.SegmentSources},
	} {
		for _, loc := range group.refs {
			ref := loc.ref
			w := want{kind: group.kind, ref: ref}

			ent := entries[w.cacheKey()]
			if ent.err != nil {
				return nil, fmt.Errorf("%s %s/%s: %w", group.kind, ref.Connection, ref.Key, ent.err)
			}

			format, _ := formatOf(ref.Key, group.kind)
			name := objectName(group.kind, ref, ent.sum.Value)

			if !slices.Contains(*group.into, name) {
				*group.into = append(*group.into, name)
				vari.objs = append(vari.objs, builtObj{
					obj: controlplane.ManifestObject{
						Name: name, Kind: group.kind, Connection: ref.Connection, Key: ref.Key, Format: format,
						Checksum: ent.sum, Size: int64(len(ent.body)),
					},
					body: ent.body, etag: ent.etag, flags: ent.flags, flagKeys: ent.flagKeys,
				})
			}
		}
	}

	if len(vari.keys) == 0 {
		for i := range vari.objs {
			vari.flagKeys = append(vari.flagKeys, vari.objs[i].flagKeys...)
		}
	}

	vari.doc = &controlplane.FlagSetDocument{
		APIVersion: controlplane.APIVersion, Kind: controlplane.DocumentKindFlagSet,
		FlagSets: []controlplane.FlagSet{set},
	}

	body, err := controlplane.MarshalFlagSet(vari.doc)
	if err != nil {
		return nil, fmt.Errorf("flag set: %w", err)
	}

	sum := controlplane.ChecksumOf(body)
	key := "flagsets/" + strings.TrimPrefix(setObjectName(unt.origin), "s-") + ".yaml"
	vari.objs = append(vari.objs, builtObj{
		obj: controlplane.ManifestObject{
			Name: setObjectName(unt.origin), Kind: controlplane.KindFlagSets, Connection: VirtualConnection, Key: key,
			Format: controlplane.FormatYAML, Checksum: sum, Size: int64(len(body)),
		},
		body: body, etag: `"` + sum.Value + `"`,
	})

	err = controlplane.ValidateFlagSetDocuments([]*controlplane.FlagSetDocument{vari.doc}, manifestOf(vari.objs))
	if err != nil {
		return nil, fmt.Errorf("flag set: %w", err)
	}

	return vari, nil
}

func manifestOf(objs []builtObj) *controlplane.Manifest {
	manifest := &controlplane.Manifest{Objects: make([]controlplane.ManifestObject, len(objs))}
	for i := range objs {
		manifest.Objects[i] = objs[i].obj
	}

	return manifest
}

// claimant is a flag set file in the choice of what to serve: the versions it may serve, best first.
type claimant struct {
	unt    *setUnit
	reason string
	cands  []*variant
	idx    int
}

func (c *claimant) chosen() *variant {
	if c.idx >= len(c.cands) {
		return nil
	}

	return c.cands[c.idx]
}

// demote moves the file to its next version, or to none, and keeps the first reason.
func (c *claimant) demote(reason string) {
	c.idx++
	c.reason = cmp.Or(c.reason, reason)
}

// choose picks, for each flag set file, the version to serve: the current one, or the last good one when the current
// one is not usable or loses a name, an API key or a public flag key that another file claims. A claim between files is
// decided by the record of who held it in the generation that is served; with no record, nobody gets it (never by the
// order of the keys of the objects, which whoever can write a file can choose). It builds the manifest.
func (s *Source) choose(units []*setUnit, ignored []string) (*result, error) {
	claimants := make([]*claimant, 0, len(units))

	for _, unt := range units {
		claim := &claimant{unt: unt}

		if unt.cur != nil {
			claim.cands = append(claim.cands, unt.cur)
		}

		if last := s.lastGood[unt.origin]; last != nil && last != unt.cur {
			claim.cands = append(claim.cands, last)
		}

		if unt.err != nil {
			claim.reason = unt.err.Error()
		}

		claimants = append(claimants, claim)
	}

	// each pass demotes at least one file or ends: a file has at most two versions
	for range versionsPerFile*len(claimants) + 1 {
		if !s.settleClaims(claimants) {
			break
		}
	}

	var (
		invalid  []Problem
		selected []*variant
		origins  []string
		next     = map[string]*variant{}
	)

	for _, claim := range claimants {
		chosen := claim.chosen()
		if chosen != nil {
			selected = append(selected, chosen)
			origins = append(origins, claim.unt.origin)
			next[claim.unt.origin] = chosen
		}

		if chosen == nil || chosen != claim.unt.cur {
			invalid = append(
				invalid,
				Problem{File: claim.unt.origin, Reason: claim.reason, KeptPrevious: chosen != nil},
			)
		}
	}

	slices.SortFunc(invalid, func(a, b Problem) int { return strings.Compare(a.File, b.File) })

	res, err := s.assemble(selected, origins)
	if err != nil {
		return nil, err
	}

	res.ignored, res.invalid = ignored, invalid[:min(len(invalid), maxProblems)]
	s.lastGood = next
	s.record(selected, origins)

	return res, nil
}

// record remembers who holds what in the generation that is now computed.
func (s *Source) record(selected []*variant, origins []string) {
	s.owner, s.keyOwner, s.pubOwner = map[string]string{}, map[string]string{}, map[string]string{}

	for i, vari := range selected {
		id := setObjectName(origins[i])
		s.owner[vari.name] = id

		for _, key := range vari.keys {
			s.keyOwner[key] = id
		}

		if len(vari.keys) == 0 {
			for _, flag := range vari.flagKeys {
				s.pubOwner[flag] = id
			}
		}
	}
}

// settleClaims finds the names, API keys and public flag keys that several chosen versions claim, lets the recorded
// owner keep each, and demotes the others. It reports whether it demoted anything.
func (s *Source) settleClaims(claimants []*claimant) bool {
	names := map[string][]*claimant{}
	keys := map[string][]*claimant{}
	pubs := map[string][]*claimant{}

	for _, claim := range claimants {
		vari := claim.chosen()
		if vari == nil {
			continue
		}

		names[vari.name] = append(names[vari.name], claim)

		for _, key := range vari.keys {
			keys[key] = append(keys[key], claim)
		}

		if len(vari.keys) == 0 {
			for _, flag := range vari.flagKeys {
				pubs[flag] = append(pubs[flag], claim)
			}
		}
	}

	demoted := false

	for _, group := range []struct {
		claims map[string][]*claimant
		owners map[string]string
		what   string
	}{
		{names, s.owner, "the flag set name"},
		{keys, s.keyOwner, "an API key"},
		{pubs, s.pubOwner, "a flag key of the public flag sets"},
	} {
		for what, contest := range group.claims {
			demoted = settle(contest, group.owners[what], group.what) || demoted
		}
	}

	return demoted
}

// settle decides one claim between files: the owner keeps it, the others lose it.
func settle(contest []*claimant, owner, what string) bool {
	if len(contest) < versionsPerFile {
		return false
	}

	var winner *claimant

	for _, claim := range contest {
		if owner != "" && setObjectName(claim.unt.origin) == owner {
			winner = claim
		}
	}

	for _, claim := range contest {
		if claim == winner {
			continue
		}

		if winner != nil {
			claim.demote(what + " is already used by " + winner.unt.origin)
		} else {
			claim.demote(what + " is claimed by several flag set files and none of them held it before")
		}
	}

	return true
}

// assemble builds the manifest of the chosen versions and validates it as a whole.
func (s *Source) assemble(selected []*variant, origins []string) (*result, error) {
	byName := map[string]struct{}{}
	served := map[string]servedObject{}
	distinct := map[string]int64{}

	var (
		objects []controlplane.ManifestObject
		flags   int
	)

	docs := make([]*controlplane.FlagSetDocument, 0, len(selected))

	order := make([]int, len(selected))
	for i := range order {
		order[i] = i
	}

	slices.SortFunc(order, func(a, b int) int { return strings.Compare(origins[a], origins[b]) })

	for _, idx := range order {
		docs = append(docs, selected[idx].doc)

		for i := range selected[idx].objs {
			obj := &selected[idx].objs[i]
			if _, dup := byName[obj.obj.Name]; dup {
				continue
			}

			byName[obj.obj.Name] = struct{}{}
			objects = append(objects, obj.obj)
			served[servedKey(obj.obj.Connection, obj.obj.Key)] = servedObject{body: obj.body, etag: obj.etag}
			distinct[obj.obj.Checksum.Value] = obj.obj.Size
			flags += obj.flags
		}
	}

	var total int64
	for _, size := range distinct {
		total += size
	}

	switch {
	case len(objects) > s.cfg.MaxObjects:
		return nil, fmt.Errorf("%w: %d objects, the limit is %d", ErrRound, len(objects), s.cfg.MaxObjects)
	case total > s.cfg.MaxTotalBytes:
		return nil, fmt.Errorf("%w: the distinct objects total %d bytes, the limit is %d", ErrRound, total,
			s.cfg.MaxTotalBytes)
	}

	slices.SortFunc(objects, func(a, b controlplane.ManifestObject) int { return strings.Compare(a.Name, b.Name) })

	manifest := &controlplane.Manifest{
		APIVersion: controlplane.APIVersion, Kind: controlplane.DocumentKindManifest, Channel: Channel, Generation: 1,
		Objects: objects,
	}

	err := controlplane.ValidateManifest(manifest, controlplane.WithMaxObjects(s.cfg.MaxObjects))
	if err == nil {
		err = controlplane.ValidateFlagSetDocuments(docs, manifest)
	}

	if err != nil {
		return nil, fmt.Errorf("%w: the flag sets together: %w", ErrRound, err)
	}

	canonical, err := controlplane.MarshalManifest(manifest)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal manifest: %w", ErrRound, err)
	}

	sum := sha256.Sum256(canonical)

	return &result{
		manifest: manifest,
		served:   served,
		sum:      hex.EncodeToString(sum[:]),
		flagSets: len(docs),
		flags:    flags,
	}, nil
}

// noteOwner records that the flag set file with the object name id held the name, the API keys and, for a public flag
// set, the flag keys of one flag set.
func noteOwner(
	set *controlplane.FlagSet,
	id string,
	flagKeys map[string][]string,
	owner, keyOwner, pubOwner map[string]string,
) {
	owner[set.Name] = id

	for _, key := range set.APIKeys {
		keyOwner[key] = id
	}

	if len(set.APIKeys) > 0 {
		return
	}

	for _, source := range set.Sources {
		for _, flag := range flagKeys[source] {
			pubOwner[flag] = id
		}
	}
}
