package polling_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
)

// The adversarial model: every request to the store blocks until the model releases it (so the model picks which read
// ends when), and answers either from the data at its arrival (an old answer when it comes late) or from the data at
// its release.

const (
	advSets         = "sets/"
	advYKey         = "sets/y.yaml"
	advHiddenKey    = "sets/.h.yaml"
	advDefaultSeeds = 400
	advSteps        = 70
	// advExhaustiveSteps is the depth of the exhaustive search; SEMAPHORE_MODEL_EXTRA_STEPS searches deeper.
	advExhaustiveSteps = 6
)

type advReq struct {
	ch   chan struct{}
	desc string
	id   int
}

// advBehind is an older version of a key, as a replica that has not caught up serves it.
type advBehind struct {
	modified time.Time
	body     string
	gen      int
}

type advStore struct {
	*memStore

	pending map[int]*advReq
	gen     map[string]int
	// behind is the version of each key before its last write, with the write number and the date it had: what a replica
	// that is behind still serves.
	behind  map[string]advBehind
	trace   []string
	tick    int
	next    int
	mu      sync.Mutex
	free    bool
	failing bool
	// content makes the marker of an object a hash of its bytes, as an S3 ETag is: two writes of the same bytes have the
	// same marker, whatever came between them. Otherwise the marker is the number of the write.
	content bool
}

func newAdvStore() *advStore {
	return &advStore{
		memStore: newMemStore(nil), pending: map[int]*advReq{}, gen: map[string]int{}, behind: map[string]advBehind{},
	}
}

func (s *advStore) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	var (
		obj  objectstore.Object
		err  error
		done bool
	)

	compute := func() {
		want := req.ETag
		req.ETag = ""
		obj, err = s.memStore.Get(ctx, req)
		done = true

		if err == nil {
			tag := obj.ETag
			if !s.content {
				// the write number is read at the arrival of the request, with the bytes
				tag = s.tagOf(req.Key)
				obj.Marker = tag + "/" + strconv.Itoa(len(obj.Bytes))
			}

			if want != "" && want == tag {
				obj, err = objectstore.Object{}, objectstore.ErrNotModified
			} else {
				obj.ETag = tag
				obj.Modified = s.dateOf(req.Key)
			}
		}
	}

	mode, werr := s.hold(ctx, "get "+req.Key, compute)
	if werr != nil {
		return objectstore.Object{}, werr
	}

	if mode == advLag {
		if old, ok := s.laggingRead(req); ok {
			return old.obj, old.err
		}
	}

	if !done {
		compute()
	}

	return obj, err
}

// advLagged is the answer of a replica that is behind.
type advLagged struct {
	err error
	obj objectstore.Object
}

// laggingRead is the answer of a replica that has not seen the last write of the key: the version before it, with its
// own marker and date. It reports false when the key was written once only.
func (s *advStore) laggingRead(req objectstore.GetRequest) (advLagged, bool) {
	s.mu.Lock()
	prev, ok := s.behind[req.Key]
	s.mu.Unlock()

	if !ok || int64(len(prev.body)) > req.Limit {
		return advLagged{}, false
	}

	body := []byte(prev.body)
	tag := etagOf(body)
	marker := tag + "/" + strconv.Itoa(len(body))

	if !s.content {
		tag = fmt.Sprintf("\"g%d\"", prev.gen)
		marker = tag + "/" + strconv.Itoa(len(body))
	}

	if req.ETag != "" && req.ETag == tag {
		return advLagged{err: objectstore.ErrNotModified}, true
	}

	return advLagged{obj: objectstore.Object{Bytes: body, ETag: tag, Marker: marker, Modified: prev.modified}}, true
}

func (s *advStore) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	var (
		page objectstore.ListPage
		err  error
		done bool
	)

	compute := func() {
		page, err = s.memStore.List(ctx, req)
		done = true

		for i := range page.Entries {
			if !s.content {
				page.Entries[i].Marker = s.markOf(page.Entries[i].Key, int(page.Entries[i].Size))
			}
		}
	}

	_, werr := s.hold(ctx, "list "+req.Prefix, compute)
	if werr != nil {
		return objectstore.ListPage{}, werr
	}

	if !done {
		compute()
	}

	return page, err
}

func (s *advStore) Head(ctx context.Context, key string) (objectstore.ListEntry, error) {
	var (
		entry objectstore.ListEntry
		err   error
		done  bool
	)

	compute := func() {
		entry, err = s.memStore.Head(ctx, key)
		done = true

		if err == nil && !s.content {
			entry.Marker = s.markOf(key, int(entry.Size))
		}
	}

	_, werr := s.hold(ctx, "head "+key, compute)
	if werr != nil {
		return objectstore.ListEntry{}, werr
	}

	if !done {
		compute()
	}

	return entry, err
}

// Modes of a held request: it answers with the data of the moment it was released (advFresh), of the moment it arrived
// (advOld), or, for a read, with the version before the last write (advLag: a replica that is behind).
const (
	advFresh = "fresh"
	advOld   = "old"
	advLag   = "lag"
)

// hold blocks until the model releases the request, and returns its mode. early runs at arrival for the requests that
// answer with old data.
func (s *advStore) hold(ctx context.Context, desc string, early func()) (string, error) {
	s.mu.Lock()

	if s.failing {
		s.mu.Unlock()

		return advFresh, errModelDown
	}

	if s.free {
		s.trace = append(s.trace, "FREE "+desc)
		s.mu.Unlock()

		return advFresh, nil
	}

	s.next++
	req := &advReq{id: s.next, desc: desc, ch: make(chan struct{})}
	s.pending[req.id] = req
	mode := advFresh

	switch (req.id*7 + len(desc)) % 3 {
	case 0:
		mode = advOld
	case 2:
		if strings.HasPrefix(desc, "get ") {
			mode = advLag
		}
	}

	s.trace = append(s.trace, fmt.Sprintf("#%d %s %s", req.id, mode, desc))
	s.mu.Unlock()

	if mode == advOld {
		early()
	}

	select {
	case <-req.ch:
		return mode, nil
	case <-ctx.Done():
		s.mu.Lock()
		delete(s.pending, req.id)
		s.mu.Unlock()

		return mode, &objectstore.FetchError{Err: context.Cause(ctx), Reason: objectstore.ReasonError, Retryable: true}
	}
}

// put and remove count the writes of a key: the marker of a version is its write number, so that a read that straddles
// two writes of equal bytes is not mistaken for the later one (the cache of a lane trusts the marker of the listing).
// A write also dates the key (later than every date before it) and keeps the version it replaced, for a replica that is
// behind.
func (s *advStore) put(key, body string) {
	s.memStore.mu.Lock()
	before, existed := s.memStore.objects[key]
	prevDate := s.memStore.modified[key]
	s.tick++
	s.memStore.modified[key] = time.Unix(1_000_000+int64(s.tick), 0).UTC()
	s.memStore.mu.Unlock()

	s.mu.Lock()
	if existed {
		s.behind[key] = advBehind{body: string(before), gen: s.gen[key], modified: prevDate}
	}

	s.gen[key]++
	s.mu.Unlock()
	s.memStore.put(key, body)
}

func (s *advStore) remove(key string) {
	s.mu.Lock()
	s.gen[key]++
	s.mu.Unlock()
	s.memStore.remove(key)
}

// touch writes the objects again with the same bytes: the marker stays (an S3 ETag does), the date moves.
func (s *advStore) touch(keys ...string) {
	s.memStore.mu.Lock()
	defer s.memStore.mu.Unlock()

	s.tick++

	for _, k := range keys {
		s.memStore.modified[k] = time.Unix(1_000_000+int64(s.tick), 0).UTC()
	}
}

func (s *advStore) dateOf(key string) time.Time {
	s.memStore.mu.Lock()
	defer s.memStore.mu.Unlock()

	return s.memStore.modified[key]
}

// tagOf is the tag of a read: the one of the write, without the size that a listing adds (as real stores answer).
func (s *advStore) tagOf(key string) string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return fmt.Sprintf("\"g%d\"", s.gen[key])
}

func (s *advStore) markOf(key string, size int) string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return fmt.Sprintf("\"g%d\"/%d", s.gen[key], size)
}

func (s *advStore) ids() []int {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]int, 0, len(s.pending))
	for id := range s.pending {
		out = append(out, id)
	}

	slices.Sort(out)

	return out
}

func (s *advStore) descOf(id int) string {
	s.mu.Lock()
	defer s.mu.Unlock()

	if r := s.pending[id]; r != nil {
		return r.desc
	}

	return "?"
}

func (s *advStore) releaseID(id int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.trace = append(s.trace, fmt.Sprintf("release #%d", id))

	if r := s.pending[id]; r != nil {
		delete(s.pending, id)
		close(r.ch)
	}
}

func (s *advStore) heal() {
	s.mu.Lock()
	s.free, s.failing = true, false
	ids := make([]*advReq, 0, len(s.pending))

	for id, r := range s.pending {
		ids = append(ids, r)

		delete(s.pending, id)
	}

	s.mu.Unlock()

	for _, r := range ids {
		close(r.ch)
	}
}

type advChooser interface{ n(k int) int }

type advRand struct{ r *rand.Rand }

func (a advRand) n(k int) int { return a.r.IntN(k) }

// advDFS replays a recorded path and then takes the first choice; next advances to the following path.
type advDFS struct {
	path  []int
	arity []int
	pos   int
}

func (d *advDFS) n(arity int) int {
	if d.pos < len(d.path) {
		v := d.path[d.pos]
		d.arity[d.pos] = arity
		d.pos++

		return v
	}

	d.path = append(d.path, 0)
	d.arity = append(d.arity, arity)
	d.pos++

	return 0
}

// advance moves to the next path; false when every path was tried.
func (d *advDFS) advance() bool {
	d.path, d.arity = d.path[:d.pos], d.arity[:d.pos]
	d.pos = 0

	for i := len(d.path) - 1; i >= 0; i-- {
		if d.path[i]+1 < d.arity[i] {
			d.path[i]++
			d.path, d.arity = d.path[:i+1], d.arity[:i+1]

			return true
		}
	}

	return false
}

type advVer struct {
	flag    string
	visible bool
}

type advFile struct {
	lastFile time.Time
	lastMod  time.Time
	ref      flagsource.Ref
	flagKey  string
	flag     string
	last     string
	lastSig  string
	setBody  string
	setKey   string
	hist     []advVer
	lastRank int
	ptr      int
	setOn    bool
}

type advRun struct {
	t        *testing.T
	ch       advChooser
	src      *polling.Source
	sched    *tickScheduler
	out      chan flagsource.Event
	store    *advStore
	files    []*advFile
	specs    map[string]polling.SourceSpec
	current  []string
	ops      []string
	counter  int
	failures int
	biased   bool
}

func (r *advRun) failf(format string, args ...any) {
	r.failures++
	assert.Fail(r.t, fmt.Sprintf(format, args...), "ops: %s", strings.Join(r.ops, " "))
}

func (r *advRun) contained(file *advFile) bool {
	return slices.ContainsFunc(r.current, func(n string) bool { return advContains(r.specs[n], file.setKey) })
}

func advContains(spec polling.SourceSpec, key string) bool {
	return spec.Key != "" && spec.Key == key ||
		spec.Key == "" && strings.HasPrefix(key, spec.Prefix) && !strings.HasPrefix(path.Base(key), ".")
}

func (r *advRun) rank(file *advFile) int {
	for i, n := range r.current {
		if advContains(r.specs[n], file.setKey) {
			return i + 1
		}
	}

	return 0
}

func (r *advRun) version(file *advFile) advVer {
	return advVer{flag: file.flag, visible: file.setOn && r.contained(file)}
}

func (r *advRun) record() {
	for _, file := range r.files {
		if v := r.version(file); v != file.hist[len(file.hist)-1] {
			file.hist = append(file.hist, v)
		}
	}
}

func (r *advRun) newFlag() string {
	r.counter++

	return flagFile(r.counter)
}

func (r *advRun) fileOf(ref flagsource.Ref) *advFile {
	for _, file := range r.files {
		if file.ref == ref {
			return file
		}
	}

	return nil
}

func advVal(b []byte) string {
	_, after, found := strings.Cut(string(b), "v: ")
	if !found {
		return "?"
	}

	value, _, _ := strings.Cut(after, "}")

	return value
}

func (r *advRun) observe(event *flagsource.Event) {
	switch event.Kind {
	case flagsource.KindSet, flagsource.KindGone:
		r.observeState(event)
	case flagsource.KindPass:
		for _, file := range r.files {
			if file.last == "" || slices.Contains(event.Present, file.ref) ||
				slices.ContainsFunc(
					event.Incomplete,
					func(inc flagsource.Incomplete) bool { return inc.Scope.Contains(file.ref) },
				) {
				continue
			}

			r.failf("%s: end of a pass leaves out a held file", file.ref)
		}
	case flagsource.KindUnreadable:
		if file := r.fileOf(event.Set); file != nil {
			file.lastSig = "unreadable"
		}
	default:
	}
}

// observeState checks a state or a Gone against the history of its file.
func (r *advRun) observeState(event *flagsource.Event) {
	file := r.fileOf(event.Set)
	if file == nil {
		r.failf("event for unknown file %s", event.Set)

		return
	}

	sig, id := goneKey, ""

	if event.Kind == flagsource.KindSet {
		id = string(event.Files[0].Bytes)
		// the form of a marker is not part of the state: a listing and a read say the same tag in two forms
		sig = fmt.Sprintf("%s|%d|%v|%v", id, event.Rank, event.Modified, event.Files[0].Modified)
		r.ops = append(r.ops, fmt.Sprintf("<SET %s v%s r%d>", event.Set.Key, advVal(event.Files[0].Bytes), event.Rank))

		if want := r.rank(file); want != event.Rank {
			r.failf("%s: state with rank %d, the current rank is %d", event.Set, event.Rank, want)
		}
	} else {
		r.ops = append(r.ops, "<GONE "+event.Set.Key+">")
	}

	idx := file.versionFrom(event.Kind, id)
	if idx < 0 {
		r.failf("%s: STALE: a state older than the one before it or never there (kind %d)", event.Set, event.Kind)

		return
	}

	file.ptr = idx

	if sig == file.lastSig {
		r.failf("%s: the same state twice in a row (%q)", event.Set, sig)
	}

	file.last, file.lastSig = id, sig

	if event.Kind == flagsource.KindSet {
		file.lastRank, file.lastMod, file.lastFile = event.Rank, event.Modified, event.Files[0].Modified
	}
}

// versionFrom is the first version from the pointer on that a state (or a Gone) can be of, -1 when there is none.
func (file *advFile) versionFrom(kind flagsource.Kind, id string) int {
	for i := file.ptr; i < len(file.hist); i++ {
		if kind == flagsource.KindGone && !file.hist[i].visible ||
			kind == flagsource.KindSet && file.hist[i].flag == id {
			return i
		}
	}

	return -1
}

func (r *advRun) settle() {
	synctest.Wait()

	for {
		select {
		case ev := <-r.out:
			r.observe(&ev)
		default:
			return
		}
	}
}

func (r *advRun) setSources(names []string) {
	specs := make([]polling.SourceSpec, 0, len(names))
	for _, n := range names {
		specs = append(specs, r.specs[n])
	}

	_, err := r.src.SetSources(specs)
	require.NoError(r.t, err)

	r.current = names
	r.ops = append(r.ops, fmt.Sprintf("sources%v", names))
}

func (r *advRun) randomSources(all []string) []string {
	pool := slices.Clone(all)

	for i := len(pool) - 1; i > 0; i-- {
		j := r.ch.n(i + 1)
		pool[i], pool[j] = pool[j], pool[i]
	}

	return pool[:1+r.ch.n(len(pool))]
}

func (r *advRun) putFlag(file *advFile, revert bool) {
	content := r.newFlag()

	// a revert brings back the bytes of an older write: a store whose marker is a hash gives them their old marker again
	if revert {
		var older []string

		for _, e := range file.hist {
			if e.flag != file.flag && !slices.Contains(older, e.flag) {
				older = append(older, e.flag)
			}
		}

		if len(older) > 0 {
			content = older[r.ch.n(len(older))]
		}
	}

	file.flag = content
	r.store.put(file.flagKey, content)
	r.ops = append(r.ops, fmt.Sprintf("put(%s=v%s)", file.flagKey, advVal([]byte(content))))
}

func (r *advRun) toggle(file *advFile) {
	file.setOn = !file.setOn

	if file.setOn {
		r.store.put(file.setKey, file.setBody)
	} else {
		r.store.remove(file.setKey)
	}

	r.ops = append(r.ops, fmt.Sprintf("toggle(%s on=%v)", file.setKey, file.setOn))
}

// randomStep is one step of the random model.
func (r *advRun) randomStep(all []string) {
	ids := r.store.ids()
	lanes := r.sched.ids()
	file := r.files[r.ch.n(len(r.files))]

	roll := r.ch.n(100)

	if r.biased {
		// few releases, many changes of the order of the same two or three sources: long reads that end late
		roll = []int{0, 0, 45, 45, 60, 60, 60, 68, 80, 80, 80, 80, 80, 80, 91, 99}[r.ch.n(16)]
		all = []string{"P", "K", "P2"}
		file = r.files[0]
	}

	switch {
	case roll < 40 && len(ids) > 0:
		id := ids[r.ch.n(len(ids))]
		r.ops = append(r.ops, "rel("+r.store.descOf(id)+")")
		r.store.releaseID(id)
	case roll < 55 && len(lanes) > 0:
		id := lanes[r.ch.n(len(lanes))]
		r.ops = append(r.ops, "tick")
		r.sched.tick(id)
	case roll < 67:
		r.putFlag(file, r.ch.n(3) == 0)
	case roll < 70:
		r.toggle(file)
	case roll < 76:
		file2 := file
		r.store.touch(file2.setKey, file2.flagKey)
		r.ops = append(r.ops, "touch("+file2.setKey+")")
	case roll < 92:
		r.setSources(r.randomSources(all))
	case roll < 93:
		r.store.mu.Lock()
		r.store.failing = !r.store.failing
		on := r.store.failing
		r.store.mu.Unlock()
		r.ops = append(r.ops, fmt.Sprintf("fail=%v", on))
	default:
		for _, id := range ids {
			r.store.releaseID(id)
		}

		r.ops = append(r.ops, "relall")
	}

	r.record()
}

func (r *advRun) quiesce() {
	r.store.heal()
	r.ops = append(r.ops, "QUIESCE")
	r.settle()

	for range 6 {
		for _, id := range r.sched.ids() {
			r.sched.tick(id)
		}

		r.src.Nudge()
		r.settle()
	}
}

func (r *advRun) check() {
	defer func() {
		if r.failures > 0 {
			trace := r.store.trace
			r.t.Logf("store trace (last 60): %s", strings.Join(trace[max(0, len(trace)-60):], " | "))
		}
	}()

	for _, file := range r.files {
		ownerIsKey := false

		for _, name := range r.current {
			if advContains(r.specs[name], file.setKey) {
				ownerIsKey = r.specs[name].Key != ""

				break
			}
		}

		switch {
		case !file.setOn && ownerIsKey:
		case !r.contained(file):
			r.expectf(file.last == "", "%s: no source contains it: want gone", file.ref)
		default:
			r.checkHeld(file, ownerIsKey)
		}
	}
}

// expect fails the run when the condition does not hold.
func (r *advRun) expectf(ok bool, format string, args ...any) {
	if !ok {
		r.failf(format, args...)
	}
}

// checkHeld compares what the consumer holds of a file that a source contains with its store: content, rank and dates.
func (r *advRun) checkHeld(file *advFile, ownerIsKey bool) {
	want := file.flag
	if !file.setOn {
		want = ""
	}

	r.expectf(want == file.last, "%s: consumer is not on the store (%q, want %q)", file.ref, file.last, want)

	if !file.setOn || file.last == "" {
		return
	}

	r.expectf(r.rank(file) == file.lastRank, "%s: the consumer holds rank %d, the current one is %d", file.ref,
		file.lastRank, r.rank(file))
	// a key source reads its flag set file conditionally on the marker: a new date alone is a 304, so only a listing
	// moves the date of the flag set file
	r.expectf(ownerIsKey || r.store.dateOf(file.setKey).Equal(file.lastMod), "%s: set date %v want %v", file.ref,
		file.lastMod, r.store.dateOf(file.setKey))
	r.expectf(r.store.dateOf(file.flagKey).Equal(file.lastFile), "%s: flag file date %v want %v", file.ref,
		file.lastFile, r.store.dateOf(file.flagKey))
}

func newAdvRun(t *testing.T, chooser advChooser, content bool) (*advRun, []string) {
	t.Helper()

	store := newAdvStore()
	store.content = content
	r := &advRun{
		t: t, ch: chooser, sched: newTickScheduler(), out: make(chan flagsource.Event, 1<<16), store: store,
		specs: map[string]polling.SourceSpec{
			"P":  {Connection: "c", Prefix: advSets},
			"K":  {Connection: "c", Key: "sets/sub/x.yaml"},
			"P2": {Connection: "c", Prefix: "sets/sub/"},
			"KY": {Connection: "c", Key: advYKey},
			"KH": {Connection: "c", Key: advHiddenKey},
		},
	}

	for _, item := range []struct{ set, body, flagKey string }{
		{"sets/sub/x.yaml", setA, fileA}, {advYKey, setB, fileB}, {advHiddenKey, hiddenSet, hiddenFlagKey},
	} {
		file := &advFile{
			ref: flagsource.Ref{
				Connection: "c",
				Key:        item.set,
			}, setKey: item.set, setBody: item.body, flagKey: item.flagKey,
			flag: r.newFlag(), setOn: true,
		}
		r.files = append(r.files, file)
		store.put(item.flagKey, file.flag)
		store.put(item.set, item.body)
	}

	return r, []string{"P", "K", "P2", "KY", "KH"}
}

func (r *advRun) start(ctx context.Context, names []string) chan error {
	specs := make([]polling.SourceSpec, 0, len(names))
	for _, n := range names {
		specs = append(specs, r.specs[n])
	}

	src, err := polling.New(&polling.Config{
		Backends: map[string]polling.Backend{"c": {Store: r.store, Lister: r.store}}, Sources: specs,
		Concurrency: 2, DisableJitter: true, Scheduler: r.sched,
	})
	require.NoError(r.t, err)

	r.src, r.current = src, names
	for _, file := range r.files {
		file.hist = []advVer{r.version(file)}
	}

	r.ops = append(r.ops, fmt.Sprintf("start%v", names))

	done := make(chan error, 1)

	go func() { done <- src.Run(ctx, r.out) }()

	return done
}

func runAdvRandom(t *testing.T, seed uint64, steps int, biased, content bool) {
	t.Helper()

	synctest.Test(t, func(t *testing.T) {
		r, all := newAdvRun(t, advRand{rand.New(rand.NewPCG(seed, 0xad7))}, content)
		r.biased = biased
		ctx, cancel := context.WithCancel(t.Context())
		done := r.start(ctx, r.randomSources(all))

		r.settle()

		for range steps {
			r.randomStep(all)
			r.settle()
		}

		r.quiesce()
		r.check()

		cancel()
		synctest.Wait()
		require.NoError(t, <-done)
	})
}

// advSeeds is the number of seeds of a model: the default keeps the run short; SEMAPHORE_MODEL_SEEDS runs more.
func advSeeds(def int) int {
	if value, ok := os.LookupEnv(modelSeedsEnv); ok {
		count, err := strconv.Atoi(value)
		if err == nil && count > 0 {
			return count
		}
	}

	return def
}

// The seeds that found the rare schedules of the third review (a late lane that no longer owns a file brings it back
// after its Gone, an old read that ends after the file came back). The goroutines of a synctest bubble run in any
// order, so a seed gives its operations but not always the same interleaving: each runs many times.
func TestSource_Run_AdversarialModelSeedsOfTheReview(t *testing.T) {
	t.Parallel()

	for _, seed := range []uint64{59, 715} {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			t.Parallel()

			for range 30 {
				runAdvRandom(t, seed, advSteps, false, false)
			}
		})
	}
}

// Random schedules: every request of the store is held, and the model chooses which read ends when (a read that ends
// late answers with the data of its arrival, so a listing and the read that follows it can disagree on the version),
// when a lane ticks, and what changes. A read may also be answered by a replica that is behind (the version before the
// last write, with its own marker and date). The marker of the store is the number of the write (even seeds), or a hash
// of the bytes, as an S3 ETag is (odd seeds): then a write back to old bytes brings an old marker back (issue 322).
func TestSource_Run_AdversarialModel(t *testing.T) {
	t.Parallel()

	for _, biased := range []bool{false, true} {
		t.Run(fmt.Sprintf("biased=%v", biased), func(t *testing.T) {
			t.Parallel()
			runSeeds(t, advSeeds(advDefaultSeeds), func(t *testing.T, seed uint64) {
				t.Helper()
				// the seeds are shared between the two kinds of marker: an odd seed runs on a store with a content hash
				runAdvRandom(t, seed, advSteps, biased, seed%2 == 1)
			})
		})
	}
}

// exhaustive: sources [P,K] (or [K,P]), one file x. Scenario ops: put v2, swap sources, put v3 in every order against
// every release of a held request and every tick of a lane, to a fixed number of steps.
// plan is the operations of an exhaustive script, in order.
func (r *advRun) plan(script string) []func() {
	var plan []func()

	for op := range strings.SplitSeq(script, ",") {
		switch op {
		case "put":
			plan = append(plan, func() { r.putFlag(r.files[0], false) })
		case "revert":
			plan = append(plan, func() { r.putFlag(r.files[0], true) })
		case "swap":
			plan = append(plan, func() {
				cur := slices.Clone(r.current)
				slices.Reverse(cur)
				r.setSources(cur)
			})
		case "drop":
			plan = append(plan, func() { r.setSources(r.current[:1]) })
		case "del":
			plan = append(plan, func() { r.toggle(r.files[0]) })
		case "fail":
			plan = append(plan, func() {
				r.store.mu.Lock()
				r.store.failing = !r.store.failing
				r.store.mu.Unlock()
			})
		}
	}

	return plan
}

func runAdvPath(t *testing.T, dfs *advDFS, script string, steps int, content bool) int {
	t.Helper()

	fails := 0

	synctest.Test(t, func(t *testing.T) {
		r, _ := newAdvRun(t, dfs, content)
		r.files = r.files[:1] // x only
		r.store.memStore.remove(advYKey)

		ctx, cancel := context.WithCancel(t.Context())
		done := r.start(ctx, []string{"P", "K"})

		r.settle()

		plan := r.plan(script)

		next := 0

		for range steps {
			ids, lanes := r.store.ids(), r.sched.ids()
			opts := len(ids) + len(lanes)

			if next < len(plan) {
				opts++
			}

			if opts == 0 {
				break
			}

			choice := dfs.n(opts)

			switch {
			case choice < len(ids):
				r.ops = append(r.ops, "rel("+r.store.descOf(ids[choice])+")")
				r.store.releaseID(ids[choice])
			case choice < len(ids)+len(lanes):
				r.ops = append(r.ops, "tick")
				r.sched.tick(lanes[choice-len(ids)])
			default:
				plan[next]()
				next++
			}

			r.record()
			r.settle()
		}

		for ; next < len(plan); next++ {
			plan[next]()
			r.record()
			r.settle()
		}

		r.quiesce()
		r.check()

		cancel()
		synctest.Wait()
		require.NoError(t, <-done)

		fails = r.failures
	})

	return fails
}

// advExtraSteps are the steps that SEMAPHORE_MODEL_EXTRA_STEPS adds to the exhaustive search (for a longer run).
func advExtraSteps() int {
	value, ok := os.LookupEnv("SEMAPHORE_MODEL_EXTRA_STEPS")
	if !ok {
		return 0
	}

	count, err := strconv.Atoi(value)
	if err != nil || count < 0 {
		return 0
	}

	return count
}

// advScripts are the operations that the exhaustive search puts among the releases of held requests and the ticks of
// the lanes, each with the number of steps it searches, and whether the marker of the store is a hash of the bytes.
func advScripts() []struct {
	script  string
	steps   int
	content bool
} {
	return []struct {
		script  string
		steps   int
		content bool
	}{
		{"put,swap,put,swap", advExhaustiveSteps, false},
		{"swap,del,swap,put", advExhaustiveSteps, false},
		{"del,swap,put,swap", advExhaustiveSteps, false},
		// the same bytes come back under the same marker of a store whose marker is a hash (issue 322)
		{"put,revert", advExhaustiveSteps, false},
		{"put,revert", advExhaustiveSteps, true},
	}
}

// Every order of the releases, the ticks and the next operation of a short script, depth first.
func TestSource_Run_AdversarialExhaustive(t *testing.T) {
	t.Parallel()

	for _, tt := range advScripts() {
		t.Run(fmt.Sprintf("%s content=%v", tt.script, tt.content), func(t *testing.T) {
			t.Parallel()

			dfs := &advDFS{}
			runs, bad := 0, 0

			for {
				runs++

				if runAdvPath(t, dfs, tt.script, tt.steps+advExtraSteps(), tt.content) > 0 {
					bad++

					t.Logf("failing path %v", dfs.path[:dfs.pos])

					if bad > 3 {
						break
					}
				}

				if !dfs.advance() {
					break
				}
			}

			assert.Zero(t, bad, "%d paths of %d fail", bad, runs)
		})
	}
}

// No tick, no put: only reads that end, changes of the sources and a healed store. The change of the sources wakes
// every lane, so with no tick at all the consumer ends on what the store holds (rank included).
func TestSource_Run_AdversarialModelNoTick(t *testing.T) {
	t.Parallel()

	runSeeds(t, advSeeds(advDefaultSeeds), runAdvNoTick)
}

// runAdvNoTick runs one seed of the model with no tick and no put.
func runAdvNoTick(t *testing.T, seed uint64) {
	t.Helper()

	synctest.Test(t, func(t *testing.T) {
		run, all := newAdvRun(t, advRand{rand.New(rand.NewPCG(seed, 0x7ee))}, false)
		ctx, cancel := context.WithCancel(t.Context())
		done := run.start(ctx, run.randomSources(all))

		run.settle()

		for range 40 {
			ids := run.store.ids()

			switch roll := run.ch.n(10); {
			case roll < 4 && len(ids) > 0:
				id := ids[run.ch.n(len(ids))]
				run.ops = append(run.ops, "rel("+run.store.descOf(id)+")")
				run.store.releaseID(id)
			case roll < 9:
				run.setSources(run.randomSources(all))
			default:
				for _, id := range ids {
					run.store.releaseID(id)
				}

				run.ops = append(run.ops, "relall")
			}

			run.record()
			run.settle()
		}

		run.store.heal()
		run.ops = append(run.ops, "HEAL-NO-TICK")
		run.settle()
		run.check()

		cancel()
		synctest.Wait()
		require.NoError(t, <-done)
	})
}

// advFreeStore is a store that answers every request at once.
func advFreeStore(files map[string]string) *advStore {
	store := newAdvStore()
	store.free = true

	for key, body := range files {
		store.memStore.put(key, body)
	}

	return store
}

// advTwoSources runs a source over the store a, with the store b ready for a source that is added.
func advTwoSources(t *testing.T) (*polling.Source, chan flagsource.Event, func()) {
	t.Helper()

	first := advFreeStore(map[string]string{"sets/x.yaml": setA, fileA: flagFile(1)})
	second := advFreeStore(map[string]string{advYKey: setB, fileB: flagFile(1)})

	src, err := polling.New(&polling.Config{
		Backends: map[string]polling.Backend{"a": {Store: first, Lister: first}, "b": {Store: second, Lister: second}},
		Sources:  []polling.SourceSpec{{Connection: "a", Prefix: advSets}}, Concurrency: 2, DisableJitter: true,
	})
	require.NoError(t, err)

	out := make(chan flagsource.Event, 1024)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)

	go func() { done <- src.Run(ctx, out) }()

	synctest.Wait()
	drainEvents(out)

	return src, out, func() {
		cancel()
		require.NoError(t, <-done)
	}
}

// SetSources only says that the places changed: Run makes the lanes, and the lane of a source that was added looks at
// its place at once. Nudge asks every lane for another pass: a change that comes while the first look of the new place
// is in flight is read by the pass that Nudge asks for, not by the next interval.
func TestSource_Nudge_AfterASourceWasAddedReadsIt(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		run := startAddedAndRemoved(t, onlyA(), nil)

		synctest.Wait()
		drainEvents(run.out)

		// the first read of the flag file of the new place answers with the old value, late
		run.b.slowRead(flagFile(1))
		run.set(t, withB())
		synctest.Wait()
		awaitEntered(t, run.b)

		run.b.put(fileB, flagFile(2))
		require.True(t, run.src.Nudge())
		synctest.Wait()

		run.b.release()
		synctest.Wait()

		var values []int

		for _, event := range drainEvents(run.out) {
			if event.Kind == flagsource.KindSet && event.Set.Key == advYKey {
				values = append(values, valueOf(&event))
			}
		}

		assert.Equal(t, []int{1, 2}, values, "the new place was read again by the pass that Nudge asked for")

		run.stop(t)
	})
}

// addedAndRemoved is a running source on the store a (free), with the store b ready for a source that is added and the
// store c for a source whose read does not stop when its context ends.
type addedAndRemoved struct {
	src    *polling.Source
	out    chan flagsource.Event
	b, c   *gatedStore
	cancel context.CancelFunc
	done   chan error
}

// onlyA(), withB and withC are the sources of a run: the place a alone, and with the place b or c.
func onlyA() []polling.SourceSpec { return []polling.SourceSpec{{Connection: "a", Prefix: advSets}} }

func withB() []polling.SourceSpec {
	return []polling.SourceSpec{{Connection: "a", Prefix: advSets}, {Connection: "b", Prefix: advSets}}
}

func withC() []polling.SourceSpec {
	return []polling.SourceSpec{{Connection: "a", Prefix: advSets}, {Connection: "c", Prefix: advSets}}
}

// startAddedAndRemoved starts the source; before runs first, so that a store is set up before the first request.
func startAddedAndRemoved(t *testing.T, specs []polling.SourceSpec, before func(*addedAndRemoved)) *addedAndRemoved {
	t.Helper()

	first := advFreeStore(map[string]string{"sets/x.yaml": setA, fileA: flagFile(1)})
	run := &addedAndRemoved{
		b:    newGatedStore(map[string]string{advYKey: setB, fileB: flagFile(1)}),
		c:    newGatedStore(map[string]string{"sets/z.yaml": setB, fileB: flagFile(1)}),
		out:  make(chan flagsource.Event, 1024),
		done: make(chan error, 1),
	}

	src, err := polling.New(&polling.Config{
		Backends: map[string]polling.Backend{
			"a": {Store: first, Lister: first}, "b": {Store: run.b, Lister: run.b}, "c": {Store: run.c, Lister: run.c},
		},
		Sources: specs, Concurrency: 2, DisableJitter: true,
	})
	require.NoError(t, err)

	run.src = src

	if before != nil {
		before(run)
	}

	var ctx context.Context

	ctx, run.cancel = context.WithCancel(t.Context())

	go func() { run.done <- src.Run(ctx, run.out) }()

	return run
}

func (r *addedAndRemoved) set(t *testing.T, specs []polling.SourceSpec) {
	t.Helper()

	_, err := r.src.SetSources(specs)
	require.NoError(t, err)
}

// settled checks what is left of an added and removed source: Refresh returns, one source is in the status, and the
// last end of a pass has no place that never ended its first look.
func (r *addedAndRemoved) settled(t *testing.T) []flagsource.Event {
	t.Helper()

	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()

	require.NoError(t, r.src.Refresh(ctx))
	assert.Len(t, r.src.Stats().Sources, 1)

	events := drainEvents(r.out)
	assert.Empty(t, lastPassOf(t, events).Incomplete, "a place that never ended its first look")

	return events
}

func (r *addedAndRemoved) stop(t *testing.T) {
	t.Helper()

	r.cancel()
	require.NoError(t, <-r.done)
}

// lastPassOf is the last end of a pass among the events; it fails the test when there is none.
func lastPassOf(t *testing.T, events []flagsource.Event) flagsource.Event {
	t.Helper()

	for i := range slices.Backward(events) {
		if events[i].Kind == flagsource.KindPass {
			return events[i]
		}
	}

	require.FailNow(t, "no pass ended")

	return flagsource.Event{}
}

// A source that is added and removed again leaves nothing behind. The lane of the added source starts before it is
// removed (its first look is held): the pass in between names the place as incomplete, as a place that has not ended
// its first look is never taken for removed, and no pass names it after the removal.
func TestSource_SetSources_AddedAndRemovedAgainLeavesNoLane(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		run := startAddedAndRemoved(t, onlyA(), func(r *addedAndRemoved) { r.b.hangOn("list") })

		synctest.Wait()
		drainEvents(run.out)

		run.set(t, withB())
		synctest.Wait()

		between := lastPassOf(t, drainEvents(run.out))
		require.Len(t, between.Incomplete, 1, "the place that has not ended its first look")
		assert.Equal(t, flagsource.Scope{Connection: "b", Prefix: advSets}, between.Incomplete[0].Scope)

		run.set(t, onlyA())
		synctest.Wait()

		run.settled(t)
		run.stop(t)
	})
}

// The same source added and removed while Run is still busy with an earlier change (a lane that does not stop for its
// context holds it): the lanes never see the added source, and no pass names it.
func TestSource_SetSources_AddedAndRemovedBeforeTheLanesFollowLeavesNoLane(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		run := startAddedAndRemoved(t, withC(), func(r *addedAndRemoved) { r.c.slowReadBlind(setB) })

		synctest.Wait()
		awaitEntered(t, run.c)
		drainEvents(run.out)

		// Run is stopping the lane of c, whose read does not end: it follows the sources again when that read answers
		run.set(t, onlyA())
		synctest.Wait()

		run.set(t, withB())
		run.set(t, onlyA())
		synctest.Wait()

		run.c.release()
		synctest.Wait()

		events := run.settled(t)

		for _, event := range events {
			for _, inc := range event.Incomplete {
				assert.NotEqual(t, "b", inc.Scope.Connection, "the source was never looked at")
			}
		}

		assert.Zero(t, run.b.requests.Load(), "the store of the added source was not asked")

		run.stop(t)
	})
}

// After Run returned, no lane is left, and SetSources, Nudge and Stats neither panic nor start anything.
func TestSource_SetSources_AfterRunReturnedLeavesNoLane(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		src, _, stop := advTwoSources(t)

		stop()
		synctest.Wait()

		_, err := src.SetSources(
			[]polling.SourceSpec{{Connection: "a", Prefix: advSets}, {Connection: "b", Prefix: advSets}},
		)
		require.NoError(t, err)
		synctest.Wait()

		assert.Empty(t, src.Stats().Sources)
		assert.Zero(t, src.Stats().Running)
		assert.True(t, src.Nudge(), "Nudge reaches the lane of Poll")
	})
}

// SetSources never waits for a store: a source that hangs is neither waited for when it stays nor when it is removed.
func TestSource_SetSources_TakesNoTimeWithAHungStore(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		hung := newAdvStore()
		hung.memStore.put("sets/x.yaml", setA)

		live := advFreeStore(map[string]string{advYKey: setB, fileB: flagFile(1)})

		src, err := polling.New(&polling.Config{
			Backends: map[string]polling.Backend{"a": {Store: hung, Lister: hung}, "b": {Store: live, Lister: live}},
			Sources: []polling.SourceSpec{
				{Connection: "a", Prefix: advSets}, {Connection: "b", Prefix: advSets},
			},
			Concurrency: 2, DisableJitter: true,
		})
		require.NoError(t, err)

		out := make(chan flagsource.Event, 1024)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)

		go func() { done <- src.Run(ctx, out) }()

		synctest.Wait()

		before := time.Now()

		_, err = src.SetSources(
			[]polling.SourceSpec{{Connection: "b", Prefix: advSets}, {Connection: "a", Prefix: advSets}},
		)
		require.NoError(t, err)
		_, err = src.SetSources([]polling.SourceSpec{{Connection: "b", Prefix: advSets}})
		require.NoError(t, err)

		assert.Equal(t, before, time.Now(), "SetSources took time")

		synctest.Wait()

		require.NoError(t, src.Refresh(ctx), "the removed hung source is not waited for")

		cancel()
		require.NoError(t, <-done)
	})
}
