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
	"time"
	"unicode"

	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/cmdhelpers/cmdlog"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/controlplane/flagcheck"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
	"github.com/blackbirdworks/semaphore/internal/ratelimit"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// errCannotList is why a connection could not be listed: its kind has no listing.
var errCannotList = errors.New("the connection cannot list")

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
	// maxPrefixEntries is the number of prefix entries one flag set file may have: each costs one list request per round.
	maxPrefixEntries = 16
	// maxHeld is the number of released names and API keys the source holds for their owners at one time.
	maxHeld = 5000
	// maxShown is the length of a text of a flag set file that an error repeats.
	maxShown = 40
	// maxMissSkip is the largest number of rounds a missing flag file is not asked for again; the first wait is
	// firstMissSkip, and each one is missGrowth times the one before.
	maxMissSkip   = 8
	firstMissSkip = 2
	missGrowth    = 2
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
	// Now reads the time; nil is clock.Now.
	Now func() time.Time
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
	// ClaimGrace is how long a flag set name or API key that its flag set file released (the file is gone, or no
	// longer claims it) stays reserved for that file before another file may take it. Zero turns it off.
	ClaimGrace time.Duration
}

// Source computes the manifest. It is safe for concurrent use; the rounds are serialised.
type Source struct {
	// NoLifecycle: the source holds nothing to release. The stores of its backends belong to the relay core, which
	// releases them once (see [manifestreader.ReleaseStores]); the source must not close them a second time.
	manifestreader.NoLifecycle

	log      *slog.Logger
	backends map[string]Backend
	cache    map[string]*entry
	// lastGood is the last good version of each flag set file, by the name of its object.
	lastGood map[string]*variant
	// misses remembers the flag files that were missing, by cache key.
	misses map[string]miss
	// owner and keyOwner say which flag set file held a flag set name and an API key (by its hash) in the generation
	// that is served, or held it until a time when the file released it; pubOwner says which one held a flag key of
	// the public flag sets. A name, key or flag key that two files claim stays with its owner, and with nobody when
	// there is none.
	owner    map[string]holder
	keyOwner map[string]holder
	pubOwner map[string]string
	now      func() time.Time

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

	stats   Status
	gen     uint64
	roundNo uint64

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
	// missing tells that the object does not exist; skipped, that this was known without asking for it.
	missing bool
	skipped bool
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
	// absent tells that a listing of this round says the object does not exist; skipMiss, that it was missing in an
	// earlier round and is not asked for again yet.
	absent   bool
	skipMiss bool
}

// located is an object a flag set file names: where it is, and what the listing said of it when it came from one.
type located struct {
	ref    FileRef
	marker string
	size   int64
	// explicit tells that a flag set file named the key itself; absent, that a listing of the round does not have it.
	explicit bool
	absent   bool
}

// known tells that the object is known to be missing without asking for it.
func (w *want) known() bool { return w.absent || w.skipMiss }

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

	nowFn := conf.Now
	if nowFn == nil {
		nowFn = clock.Now
	}

	return &Source{
		cfg: conf, log: logger, backends: conf.Backends, spec: spec,
		cache: map[string]*entry{}, lastGood: map[string]*variant{}, owner: map[string]holder{},
		keyOwner: map[string]holder{}, pubOwner: map[string]string{}, misses: map[string]miss{},
		served: map[string]servedObject{}, now: nowFn,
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
// keeps the generation and changed content goes above it, and the last good version of each flag set file. It does not
// restore who owns a flag set name, API key or public flag key.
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

	// Only the content comes back. Who owns a name or a key is never read from disk: no rule of correctness or
	// security depends on what is stored there, so the first round decides the claims as a start without a cache does.
	s.lastGood = restoredVariants(manifest, restored.Objects)
}

// restoredVariants rebuilds the last good version of each flag set file from a restored manifest, by the name of the
// object of its flag set document: a flag set file that is not usable in the first round after a restart keeps what
// it served before it.
func restoredVariants(manifest *controlplane.Manifest, objects [][]byte) map[string]*variant {
	byChecksum := make(map[string][]byte, len(objects))
	for _, body := range objects {
		byChecksum[controlplane.ChecksumOf(body).Value] = body
	}

	byName := map[string]*builtObj{}

	for i := range manifest.Objects {
		obj := manifest.Objects[i]

		body, ok := byChecksum[obj.Checksum.Value]
		if ok && obj.Kind != controlplane.KindFlagSets {
			byName[obj.Name] = restoredObject(&obj, body)
		}
	}

	out := map[string]*variant{}

	for i := range manifest.Objects {
		obj := &manifest.Objects[i]
		if obj.Kind != controlplane.KindFlagSets {
			continue
		}

		vari := restoredVariant(obj, byChecksum[obj.Checksum.Value], byName)
		if vari != nil {
			out[obj.Name] = vari
		}
	}

	return out
}

// restoredObject is a flag or segments object of a restored manifest with its bytes.
func restoredObject(obj *controlplane.ManifestObject, body []byte) *builtObj {
	built := &builtObj{obj: *obj, body: body, etag: `"` + obj.Checksum.Value + `"`}

	if obj.Kind == controlplane.KindFlags {
		flags, _, err := controlplane.UnmarshalFlags(body, obj.Format)
		if err == nil {
			built.flags = len(flags)
			built.flagKeys = slices.Sorted(maps.Keys(flags))
		}
	}

	return built
}

// restoredVariant is the version a restored flag set document stands for; nil when the document or an object it names
// is not there.
func restoredVariant(obj *controlplane.ManifestObject, body []byte, byName map[string]*builtObj) *variant {
	doc, _, err := controlplane.UnmarshalFlagSet(body)
	if err != nil || len(doc.FlagSets) != 1 || body == nil {
		return nil
	}

	set := &doc.FlagSets[0]
	vari := &variant{doc: doc, name: set.Name, keys: slices.Clone(set.APIKeys), restored: true}

	for _, name := range slices.Concat(set.Sources, set.SegmentSources) {
		built, ok := byName[name]
		if !ok {
			return nil
		}

		vari.objs = append(vari.objs, *built)
	}

	if len(vari.keys) == 0 {
		for j := range vari.objs {
			vari.flagKeys = append(vari.flagKeys, vari.objs[j].flagKeys...)
		}
	}

	vari.objs = append(vari.objs, builtObj{obj: *obj, body: body, etag: `"` + obj.Checksum.Value + `"`})

	return vari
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
	// restored tells that the version came back from the cache directory: it stands in for a file that cannot be
	// read, and is never what a file falls back to when it loses a claim.
	restored bool
}

// setUnit is one flag set file of a round.
type setUnit struct {
	err    error
	file   *setFile
	cur    *variant
	origin string
	// marker is the marker of the flag set file in its listing.
	marker string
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

	s.roundNo++

	lists := &listCache{memo: map[string]*listed{}}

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

	s.noteMisses(units, fileEntries)

	for _, unt := range units {
		if unt.err == nil {
			unt.cur, unt.err = variantOf(unt, fileEntries)
		}
	}

	res, err := s.choose(units, ignored, s.now())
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

// listed is the answer of one listing, kept for the round: the entries, the set of their keys, or the error.
type listed struct {
	err        error
	keys       map[string]struct{}
	connection string
	prefix     string
	entries    []manifestreader.ListEntry
}

// listCache is the listings of one round, by connection, prefix and limit.
type listCache struct {
	memo map[string]*listed
}

// has tells whether a listing of this round covers the key, and if so whether the key is in it.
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

// list lists one prefix once per round, with the limit. A failure is in the answer, so that the caller can tell a
// problem of the prefix from a failed store.
func (s *Source) list(
	ctx context.Context, lists *listCache, connection, prefix string, limit int,
) *listed {
	memo := connection + "\x00" + prefix + "\x00" + strconv.Itoa(limit)
	if found, ok := lists.memo[memo]; ok {
		return found
	}

	backend, ok := s.backends[connection]
	if !ok || backend.Lister == nil {
		return &listed{err: fmt.Errorf("%w: %q", errCannotList, connection)}
	}

	got := &listed{connection: connection, prefix: prefix}
	got.entries, got.err = backend.Lister.List(ctx, manifestreader.ListRequest{Prefix: prefix, Limit: limit})

	if got.err == nil {
		got.keys = make(map[string]struct{}, len(got.entries))
		for _, item := range got.entries {
			got.keys[item.Key] = struct{}{}
		}
	}

	lists.memo[memo] = got

	return got
}

// discover lists the sources and picks the flag set files. Only the listing of a source fails the round.
func (s *Source) discover(ctx context.Context, spec *Spec, lists *listCache) ([]want, []string, error) {
	var (
		wants   []want
		ignored []string
	)

	for _, src := range spec.Sources {
		got := s.list(ctx, lists, src.Connection, src.Prefix, listFactor*s.cfg.MaxObjects)
		if got.err != nil {
			return nil, nil, fmt.Errorf("%w: list %s/%s: %s", ErrRound, src.Connection, src.Prefix, describe(got.err))
		}

		for _, item := range got.entries {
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
// setUnit; only a failed listing of a source or of a store that is down is the failure of the round.
func (s *Source) units(
	ctx context.Context, wants []want, entries map[string]*entry, lists *listCache,
) ([]*setUnit, error) {
	var units []*setUnit

	seen := map[string]struct{}{}

	for i := range wants {
		key := wants[i].cacheKey()
		if _, dup := seen[key]; dup {
			continue
		}

		seen[key] = struct{}{}

		unt := &setUnit{
			origin: wants[i].ref.Connection + "/" + wants[i].ref.Key, src: wants[i].ref, marker: wants[i].marker,
		}
		units = append(units, unt)

		ent := entries[key]
		if ent.err != nil {
			unt.err = ent.err

			continue
		}

		unt.file = ent.set
		unt.name = cmp.Or(ent.set.Name, strings.TrimSuffix(path.Base(unt.src.Key), path.Ext(unt.src.Key)))

		if !nameRE.MatchString(unt.name) {
			unt.failf("the flag set name %s does not match ^[a-z][a-z0-9-]{0,62}$", shown(unt.name))

			continue
		}

		if len(unt.file.Flags)+len(unt.file.Segments) > maxEntries {
			unt.failf("the file lists more than %d flag files and segments files", maxEntries)

			continue
		}

		if prefixEntries(unt.file) > maxPrefixEntries {
			unt.failf("the file has more than %d prefix entries", maxPrefixEntries)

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

// prefixEntries counts the entries of a flag set file that name a prefix.
func prefixEntries(file *setFile) int {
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

// resolve turns the entries of a flags or segments list into the objects they name. A prefix costs one list.
func (s *Source) resolve(
	ctx context.Context, unt *setUnit, locs []fileLoc, kind string, lists *listCache,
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

// resolveLoc resolves one entry. A problem of the entry is recorded on the unit; only a failed store is an error.
func (s *Source) resolveLoc(
	ctx context.Context, unt *setUnit, loc *fileLoc, kind string, lists *listCache,
) ([]located, error) {
	connection := cmp.Or(loc.Connection, unt.src.Connection)

	backend, known := s.backends[connection]

	switch {
	case !known:
		unt.failf("%s: the connection %s is not one of the connections of the bootstrap file", kind, shown(connection))
	case (loc.Key == "") == (loc.Prefix == ""):
		unt.failf("%s: each entry sets exactly one of key and prefix", kind)
	case keyProblem(loc.Key+loc.Prefix) != "":
		unt.failf("%s: %s", kind, keyProblem(loc.Key+loc.Prefix))
	case loc.Key != "":
		if _, ok := formatOf(loc.Key, kind); !ok {
			unt.failf("%s: the extension of the key %s is not .yaml, .yml, .json (.toml for flags)", kind,
				shown(loc.Key))

			return nil, nil
		}

		found, present := lists.has(connection, loc.Key)

		return []located{{
			ref: FileRef{Connection: connection, Key: loc.Key}, explicit: true, absent: found && !present,
		}}, nil
	case backend.Lister == nil:
		unt.failf("%s: the connection %s cannot list a prefix", kind, shown(connection))
	default:
		return s.resolvePrefix(ctx, unt, connection, loc.Prefix, kind, lists)
	}

	return nil, nil
}

// failPrefix makes the failure of the listing of a prefix a problem of the flag set file that names it. Only a failure
// that is no answer of the store (a cancelled context, say) is returned, and fails the round.
func failPrefix(unt *setUnit, kind string, err error, where string) error {
	fetch, isFetch := errors.AsType[*manifestreader.FetchError](err)

	switch {
	case errors.Is(err, ratelimit.ErrRateLimited):
		unt.failf("%s: %s", kind, err.Error())
	case errors.Is(err, manifestreader.ErrTooManyKeys):
		unt.failf("%s: a prefix holds more than %d keys", kind, maxEntries)
	case isFetch && !fetch.Retryable:
		unt.failf("%s: the store refuses to list a prefix (%s)", kind, fetch.Reason)
	case isFetch:
		unt.failf("%s: the store cannot list a prefix now (%s)", kind, fetch.Reason)
	default:
		return fmt.Errorf("%w: list %s: %s", ErrRound, where, describe(err))
	}

	return nil
}

// resolvePrefix lists the flag files below a prefix of a flag set file. The prefix is a directory: a slash ends it, as
// for the prefix of a source. The markers and sizes of the listing go with the files, so an unchanged file costs no
// read. A prefix that holds too many keys or that the store refuses to list is a problem of this flag set file only.
func (s *Source) resolvePrefix(
	ctx context.Context, unt *setUnit, connection, prefix, kind string, lists *listCache,
) ([]located, error) {
	if !strings.HasSuffix(prefix, "/") {
		prefix += "/"
	}

	got := s.list(ctx, lists, connection, prefix, maxEntries+1)

	if got.err != nil {
		return nil, failPrefix(unt, kind, got.err, connection+"/"+prefix)
	}

	// the cap counts the keys of the listing, not only the ones that are flag files
	if len(got.entries) > maxEntries {
		unt.failf("%s: a prefix holds more than %d keys", kind, maxEntries)

		return nil, nil
	}

	var refs []located

	for _, item := range got.entries {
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

// miss is a flag file that was not there: it is not asked for again until round retryAt, if the flag set file that
// names it (by its marker) has not changed. The wait doubles each time, up to maxMissSkip rounds.
type miss struct {
	marker   string
	retryAt  uint64
	interval uint64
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
				wnt := want{
					kind: group.kind, format: format, ref: loc.ref, marker: loc.marker, size: loc.size,
					limit: s.cfg.MaxObjectBytes, absent: loc.absent,
				}

				if prev, ok := s.misses[wnt.cacheKey()]; ok && loc.explicit && unt.marker != "" &&
					prev.marker == unt.marker && s.roundNo < prev.retryAt {
					wnt.skipMiss = true
				}

				wants = append(wants, wnt)
			}
		}
	}

	return wants
}

// noteMisses remembers the flag files this round found missing, and forgets the ones that are there now or are no
// longer named.
func (s *Source) noteMisses(units []*setUnit, entries map[string]*entry) {
	next := map[string]miss{}

	for _, unt := range units {
		for _, group := range []refGroup{
			{kind: controlplane.KindFlags, refs: unt.flags},
			{kind: controlplane.KindSegments, refs: unt.segs},
		} {
			for _, loc := range group.refs {
				wnt := want{kind: group.kind, ref: loc.ref}
				key := wnt.cacheKey()

				if loc.explicit && unt.marker != "" && entries[key] != nil {
					s.noteMiss(next, key, unt.marker, entries[key])
				}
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

// describe says what failed without repeating anything the store put in its error: the reason and the cause kind.
func describe(err error) string {
	switch {
	case errors.Is(err, manifestreader.ErrNotFound):
		return "not found"
	case errors.Is(err, manifestreader.ErrTooLarge):
		return "too large"
	case errors.Is(err, manifestreader.ErrTooManyKeys):
		return "too many keys under the prefix"
	case errors.Is(err, ratelimit.ErrRateLimited):
		return "request rate limit reached"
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

// pickWants chooses the one want that is read for each object: a read that is due wins over one that waits for a
// missing object, so a flag set file whose marker changed is not held back by another that names the same object.
func pickWants(wants []want) map[string]int {
	pick := map[string]int{}

	for i := range wants {
		key := wants[i].cacheKey()
		if prev, ok := pick[key]; !ok || (wants[prev].known() && !wants[i].known()) {
			pick[key] = i
		}
	}

	return pick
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

	pick := pickWants(wants)

feed:
	for i := range wants {
		if pick[wants[i].cacheKey()] != i {
			continue
		}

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
	if w.known() {
		return &entry{err: unusable("the object does not exist"), transient: true, missing: true, skipped: true}, nil
	}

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
		stable, unstable, readErr := s.changedWhileRead(ctx, backend, w, obj.Bytes)
		if !stable {
			return unstable, readErr
		}
	}

	ent := &entry{
		listMarker: w.marker, etag: obj.ETag, body: obj.Bytes, sum: controlplane.ChecksumOf(obj.Bytes),
	}
	ent.validate(w)

	return ent, nil
}

// changedWhileRead reads the object a second time and compares: a writer that is still writing changes the bytes
// between the two reads. It tells whether the two agree, and when they do not, the entry or error of the object.
func (*Source) changedWhileRead(ctx context.Context, backend Backend, w *want, first []byte) (bool, *entry, error) {
	again, getErr := backend.Store.Get(ctx, manifestreader.GetRequest{Key: w.ref.Key, Limit: w.limit})
	if getErr != nil {
		ent, readErr := unreadable(getErr, w.limit)

		return false, ent, readErr
	}

	if !bytes.Equal(again.Bytes, first) {
		return false, &entry{err: unusable("the object changed while it was read"), transient: true}, nil
	}

	return true, nil, nil
}

// unreadable maps the failure of a read. What a read fails for because of the object that one flag set file named (it
// is missing, too large, or the store refuses the key or the access) is a problem of that file; a failure that a retry
// can fix (the network, a 5xx, throttling) is the failure of the round.
func unreadable(err error, limit int64) (*entry, error) {
	switch {
	case errors.Is(err, manifestreader.ErrNotFound):
		return &entry{err: unusable("the object does not exist"), transient: true, missing: true}, nil
	case errors.Is(err, manifestreader.ErrTooLarge):
		return &entry{err: unusable("the object is over %d bytes", limit), transient: true}, nil
	}

	if errors.Is(err, ratelimit.ErrRateLimited) {
		return &entry{err: unusable("%s", err.Error()), transient: true}, nil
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
	// demoted tells that the file lost a claim in the pass that runs.
	demoted bool
}

func (c *claimant) chosen() *variant {
	if c.idx >= len(c.cands) {
		return nil
	}

	return c.cands[c.idx]
}

// demote moves the file to its next version, or to none, and keeps the first reason.
func (c *claimant) demote(reason string) {
	c.demoted = true
	c.reason = cmp.Or(c.reason, reason)
}

// step moves a file that lost a claim in this pass to its next version, once however many claims it lost: a version
// that lost two claims at once does not take the last good version with it.
func (c *claimant) step() bool {
	if !c.demoted {
		return false
	}

	c.demoted = false
	c.idx++

	return true
}

// holder says which flag set file holds a name or an API key: id is the name of its object, origin its connection and
// key (empty after a restart, which only knows the object), until the end of the time it is held for the file after
// the file released it (zero while the file claims it).
type holder struct {
	until  time.Time
	id     string
	origin string
}

// who is how a message calls the holder.
func (h holder) who() string { return cmp.Or(h.origin, "the flag set file "+h.id) }

// keyHash is what the source remembers of an API key: never the key.
func keyHash(key string) string {
	sum := sha256.Sum256([]byte(key))

	return hex.EncodeToString(sum[:16])
}

// noteClaims records that the holder serves the name, the API keys and, for a public flag set, the flag keys of vari.
func noteClaims(vari *variant, hold holder, owner, keyOwner map[string]holder, pubOwner map[string]string) {
	owner[vari.name] = hold

	for _, key := range vari.keys {
		keyOwner[keyHash(key)] = hold
	}

	if len(vari.keys) == 0 {
		for _, flag := range vari.flagKeys {
			pubOwner[flag] = hold.id
		}
	}
}

// versions are the versions of a flag set file that can be served, the best first: the current one, then the last good
// one. A version that came back from the cache directory stands in for a file that cannot be read, and is never what
// a readable file falls back to when it loses a claim.
func (s *Source) versions(unt *setUnit) []*variant {
	var out []*variant

	if unt.cur != nil {
		out = append(out, unt.cur)
	}

	last := s.lastGood[setObjectName(unt.origin)]
	if last != nil && last != unt.cur && (unt.cur == nil || !last.restored) {
		out = append(out, last)
	}

	return out
}

// choose picks, for each flag set file, the version to serve: the current one, or the last good one when the current
// one is not usable or loses a name, an API key or a public flag key that another file claims. A claim between files is
// decided by the record of who held it in the generation that is served, or released it less than the grace period
// ago; with no record, nobody gets a contested claim (never by the order of the keys of the objects, which whoever can
// write a file can choose). It builds the manifest.
func (s *Source) choose(units []*setUnit, ignored []string, now time.Time) (*result, error) {
	claimants := make([]*claimant, 0, len(units))

	for _, unt := range units {
		claim := &claimant{unt: unt, cands: s.versions(unt)}

		if unt.err != nil {
			claim.reason = unt.err.Error()
		}

		claimants = append(claimants, claim)
	}

	// each pass demotes at least one file or ends: a file has at most two versions
	for range versionsPerFile*len(claimants) + 1 {
		if !s.settleClaims(claimants, now) {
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
			next[setObjectName(claim.unt.origin)] = chosen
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
	s.record(selected, origins, now)

	return res, nil
}

// record remembers who holds what in the generation that is now computed, and keeps a name or an API key that its
// file released for the file until the grace period is over.
func (s *Source) record(selected []*variant, origins []string, now time.Time) {
	owner, keyOwner, pubOwner := map[string]holder{}, map[string]holder{}, map[string]string{}

	for i, vari := range selected {
		noteClaims(vari, holder{id: setObjectName(origins[i]), origin: origins[i]}, owner, keyOwner, pubOwner)
	}

	s.owner = s.carry(owner, s.owner, now)
	s.keyOwner = s.carry(keyOwner, s.keyOwner, now)
	s.pubOwner = pubOwner
}

// carry adds to the claims of the round the ones that their file released, as long as they are held. At most maxHeld
// are held: the ones that end first are dropped first.
func (s *Source) carry(live, old map[string]holder, now time.Time) map[string]holder {
	if s.cfg.ClaimGrace <= 0 {
		return live
	}

	type heldClaim struct {
		what string
		hold holder
	}

	var held []heldClaim

	for what, hold := range old {
		if _, taken := live[what]; taken {
			continue
		}

		hold.until = s.heldUntil(hold, now)
		if now.Before(hold.until) {
			held = append(held, heldClaim{what: what, hold: hold})
		}
	}

	slices.SortFunc(held, func(a, b heldClaim) int {
		return cmp.Or(b.hold.until.Compare(a.hold.until), strings.Compare(a.what, b.what))
	})

	for _, claim := range held[:min(len(held), maxHeld)] {
		live[claim.what] = claim.hold
	}

	return live
}

// heldUntil is the end of the time that a name or an API key is held for its file: zero in the record while the file
// claims it, so it starts when the file is found to have released it.
func (s *Source) heldUntil(hold holder, now time.Time) time.Time {
	if hold.until.IsZero() {
		return now.Add(s.cfg.ClaimGrace)
	}

	return hold.until
}

// holderOf is the lookup of the holder of a name or an API key in a record.
func (*Source) holderOf(record map[string]holder) func(string) (holder, bool) {
	return func(what string) (holder, bool) {
		hold, ok := record[what]

		return hold, ok
	}
}

// settleClaims finds the names, API keys and public flag keys that several chosen versions claim, or that a file
// claims while another holds it, lets the holder keep each, and demotes the others. It reports whether it demoted
// anything.
func (s *Source) settleClaims(claimants []*claimant, now time.Time) bool {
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
			keys[keyHash(key)] = append(keys[keyHash(key)], claim)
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
		owners func(string) (holder, bool)
		label  func(string) string
		grace  time.Duration
	}{
		{names, s.holderOf(s.owner),
			func(what string) string { return "the flag set name " + strconv.Quote(what) }, s.cfg.ClaimGrace},
		{keys, s.holderOf(s.keyOwner),
			func(what string) string { return "the API key " + cmdlog.RedactedValue + " (sha256 " + what[:8] + ")" },
			s.cfg.ClaimGrace},
		{pubs, func(what string) (holder, bool) {
			id, ok := s.pubOwner[what]

			return holder{id: id}, ok
		},
			func(string) string { return "a flag key of the public flag sets" }, 0},
	} {
		for what, contest := range group.claims {
			hold, has := group.owners(what)
			demoted = settle(contest, hold, has, group.label(what), group.grace, now) || demoted
		}
	}

	for _, claim := range claimants {
		claim.step()
	}

	return demoted
}

// contestReason names the files that claim one name or key, and says that none held it before.
func contestReason(contest []*claimant, label string) string {
	origins := make([]string, len(contest))
	for i, claim := range contest {
		origins[i] = claim.unt.origin
	}

	slices.Sort(origins)

	return label + " is claimed by " + strings.Join(origins, " and ") + ", and none of them held it before"
}

// holderAmong is the claimant that is the file which holds the claim, nil when there is none.
func holderAmong(contest []*claimant, hold holder, has bool) *claimant {
	var winner *claimant

	for _, claim := range contest {
		if has && setObjectName(claim.unt.origin) == hold.id {
			winner = claim
		}
	}

	return winner
}

// settle decides one claim between files: the holder keeps it and the others lose it; when its file does not claim
// it, nobody gets it while it is held for that file, and when nobody held it, nobody gets it if several files claim it.
func settle(contest []*claimant, hold holder, has bool, label string, grace time.Duration, now time.Time) bool {
	// a reservation that is over holds nothing, whether or not a round pruned its record
	has = has && (hold.until.IsZero() || now.Before(hold.until))
	winner := holderAmong(contest, hold, has)

	until := hold.until
	if until.IsZero() {
		until = now.Add(grace)
	}

	switch {
	case winner != nil:
		for _, claim := range contest {
			if claim != winner {
				claim.demote(label + " is already used by " + winner.unt.origin)
			}
		}

		return len(contest) > 1
	case has && now.Before(until):
		for _, claim := range contest {
			claim.demote(label + " is held for " + hold.who() + " until " + until.UTC().Format(time.RFC3339) +
				" because that file released it; the same file gets it back at once")
		}

		return true
	case len(contest) > 1:
		reason := contestReason(contest, label)

		for _, claim := range contest {
			claim.demote(reason)
		}

		return true
	}

	return false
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
