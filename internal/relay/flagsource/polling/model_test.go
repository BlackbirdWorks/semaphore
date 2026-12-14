package polling_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
)

// The model: a seeded run of random operations on a running source (files put, changed, reverted and deleted; the
// sources added, removed, swapped and rotated; the flag set of the bootstrap file; a store that answers late, fails or
// is healed; passes of single lanes in a random order), and after each one the rules that the consumer must see:
//   - for every flag set file, no state follows a state of a newer version of that file (a version is the place of a
//     content in the history of the file, and a revert is a new version);
//   - no state is sent twice in a row;
//   - no Gone while the file is in the store and nothing but a slow answer can say otherwise;
//   - when every store is healthy and every lane has passed, the last state of each file is the one in its store (Gone
//     for a file that is not there or that no source contains).
//
// It runs in a synctest bubble, so no wall clock is read: a pass starts when the model ticks its lane (the scheduler
// holds every lane between passes) or when the source wakes it.

const (
	goneKey           = "gone"
	modelOps          = 90
	modelDefaultSeeds = 300
	modelSeedsEnv     = "SEMAPHORE_MODEL_SEEDS"
	connD             = "d"
	otherPrefix       = "other/"
	modelXKey         = setsPrefix + "sub/x.yaml"
	otherSetKey       = otherPrefix + "z.yaml"
	otherFlagKey      = "flags/z.yaml"
	hiddenSetKey      = setsPrefix + ".h.yaml"
	hiddenFlagKey     = "flags/h.yaml"
	hiddenSet         = "apiKeys: [kh]\nflags:\n  - {key: flags/h.yaml}\n"
	otherSet          = "apiKeys: [kz]\nflags:\n  - {key: flags/z.yaml}\n"
)

// tickScheduler holds every lane between its passes: a lane waits until the model ticks it or the source wakes it.
type tickScheduler struct {
	waiting map[int]chan struct{}
	seq     int
	mu      sync.Mutex
}

func newTickScheduler() *tickScheduler { return &tickScheduler{waiting: map[int]chan struct{}{}} }

func (s *tickScheduler) Wait(ctx context.Context, _ time.Duration, wake <-chan struct{}) error {
	tick := make(chan struct{})

	s.mu.Lock()
	s.seq++
	id := s.seq
	s.waiting[id] = tick
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(s.waiting, id)
		s.mu.Unlock()
	}()

	select {
	case <-ctx.Done():
		return fmt.Errorf("context: %w", context.Cause(ctx))
	case <-wake:
		return nil
	case <-tick:
		return nil
	}
}

// ids are the lanes that wait, in the order in which they began to wait.
func (s *tickScheduler) ids() []int {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]int, 0, len(s.waiting))
	for id := range s.waiting {
		out = append(out, id)
	}

	slices.Sort(out)

	return out
}

func (s *tickScheduler) tick(id int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if tick, ok := s.waiting[id]; ok {
		close(tick)
		delete(s.waiting, id)
	}
}

// modelStore is a store whose answers can be late (the data is read first, the answer waits: it is old when it comes)
// or can fail.
type modelStore struct {
	*memStore

	gate    chan struct{}
	failing bool
	gmu     sync.Mutex
}

func newModelStore(files map[string]string) *modelStore {
	return &modelStore{memStore: newMemStore(files)}
}

var errModelDown = &objectstore.FetchError{Err: errDown, Reason: objectstore.ReasonError, Retryable: true}

// lateAnswer holds the answer of a request that read its data, while the store is late.
func lateAnswer(ctx context.Context, gate chan struct{}) error {
	if gate == nil {
		return nil
	}

	select {
	case <-gate:
		return nil
	case <-ctx.Done():
		return &objectstore.FetchError{Err: context.Cause(ctx), Reason: objectstore.ReasonError, Retryable: true}
	}
}

func (m *modelStore) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	gate, failing := m.state()
	if failing {
		return objectstore.Object{}, errModelDown
	}

	obj, err := m.memStore.Get(ctx, req)

	late := lateAnswer(ctx, gate)
	if late != nil {
		return objectstore.Object{}, late
	}

	return obj, err
}

func (m *modelStore) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	gate, failing := m.state()
	if failing {
		return objectstore.ListPage{}, errModelDown
	}

	page, err := m.memStore.List(ctx, req)

	late := lateAnswer(ctx, gate)
	if late != nil {
		return objectstore.ListPage{}, late
	}

	return page, err
}

func (m *modelStore) Head(ctx context.Context, key string) (objectstore.ListEntry, error) {
	gate, failing := m.state()
	if failing {
		return objectstore.ListEntry{}, errModelDown
	}

	entry, err := m.memStore.Head(ctx, key)

	late := lateAnswer(ctx, gate)
	if late != nil {
		return objectstore.ListEntry{}, late
	}

	return entry, err
}

func (m *modelStore) state() (chan struct{}, bool) {
	m.gmu.Lock()
	defer m.gmu.Unlock()

	return m.gate, m.failing
}

func (m *modelStore) slow() {
	m.gmu.Lock()
	defer m.gmu.Unlock()

	if m.gate == nil {
		m.gate = make(chan struct{})
	}
}

func (m *modelStore) release() {
	m.gmu.Lock()
	defer m.gmu.Unlock()

	if m.gate != nil {
		close(m.gate)
		m.gate = nil
	}
}

func (m *modelStore) fail(on bool) {
	m.gmu.Lock()
	defer m.gmu.Unlock()

	m.failing = on
}

func (m *modelStore) healthy() bool {
	gate, failing := m.state()

	return gate == nil && !failing
}

// histEntry is one version of a file: its flag file, and whether a consumer may hold it (a source contains the flag set
// file, and it is there).
type histEntry struct {
	flag    string
	visible bool
}

// modelFile is a flag set file of the model: its place in the stores, and what the consumer saw of it.
type modelFile struct {
	ref     flagsource.Ref
	setKey  string
	setBody string
	flagKey string
	flag    string
	last    string
	lastKey string
	hist    []histEntry
	ptr     int
	setOn   bool
	clean   bool
}

// id is the content of the file as the consumer sees it: empty when the flag set file is not there.
func (file *modelFile) id() string {
	if !file.setOn {
		return ""
	}

	return file.flag
}

type modelRun struct {
	t        *testing.T
	rnd      *rand.Rand
	src      *polling.Source
	sched    *tickScheduler
	out      chan flagsource.Event
	stores   map[string]*modelStore
	files    map[flagsource.Ref]*modelFile
	specs    map[string]polling.SourceSpec
	bootLast string
	bootKey  string
	boot     string
	ops      []string
	bootHist []string
	current  []string
	bootPtr  int
	counter  int
}

var bootName = regexp.MustCompile(`"name":"(d\d+)"`)

func (r *modelRun) failf(format string, args ...any) {
	r.t.Helper()
	assert.Fail(r.t, fmt.Sprintf(format, args...), "ops: %s", strings.Join(r.ops, " "))
}

func (r *modelRun) newFlag() string {
	r.counter++

	return flagFile(r.counter)
}

func (r *modelRun) store(connection string) *modelStore { return r.stores[connection] }

// version is the file as it is now.
func (r *modelRun) version(file *modelFile) histEntry {
	return histEntry{flag: file.flag, visible: file.setOn && r.contained(file)}
}

// record adds to the history of every file the version that a change made.
func (r *modelRun) record() {
	for _, file := range r.files {
		if v := r.version(file); v != file.hist[len(file.hist)-1] {
			file.hist = append(file.hist, v)
		}
	}
}

func (r *modelRun) mutate(file *modelFile, apply func(file *modelFile)) {
	apply(file)
	file.clean = r.store(file.ref.Connection).healthy()
}

func (r *modelRun) putFlag(file *modelFile, revert bool) {
	content := r.newFlag()

	if revert {
		var older []string

		for _, entry := range file.hist {
			if entry.flag != file.flag && !slices.Contains(older, entry.flag) {
				older = append(older, entry.flag)
			}
		}

		if len(older) > 0 {
			content = older[r.rnd.IntN(len(older))]
		}
	}

	r.mutate(file, func(file *modelFile) {
		file.flag = content
		r.store(file.ref.Connection).put(file.flagKey, content)
	})
}

func (r *modelRun) toggleSet(file *modelFile) {
	r.mutate(file, func(file *modelFile) {
		file.setOn = !file.setOn

		if file.setOn {
			r.store(file.ref.Connection).put(file.setKey, file.setBody)
		} else {
			r.store(file.ref.Connection).remove(file.setKey)
		}
	})
}

func (r *modelRun) setSources(names []string) {
	specs := make([]polling.SourceSpec, 0, len(names))
	for _, name := range names {
		specs = append(specs, r.specs[name])
	}

	_, err := r.src.SetSources(specs)
	require.NoError(r.t, err)

	r.current = names
}

func (r *modelRun) randomSources() []string {
	all := []string{"prefix", "key-x", "prefix-x", "key-y", "prefix-d", "key-h"}
	r.rnd.Shuffle(len(all), func(i, j int) { all[i], all[j] = all[j], all[i] })

	return all[:1+r.rnd.IntN(len(all)-1)]
}

func (r *modelRun) setDefault() {
	if r.boot != "" && r.rnd.IntN(2) == 0 {
		r.src.SetDefault(nil)
		r.boot = ""
		r.bootHist = append(r.bootHist, "")

		return
	}

	r.counter++
	r.boot = "d" + strconv.Itoa(r.counter)
	r.src.SetDefault(&flagsource.SetFile{Name: r.boot, APIKeys: []string{"kd"}})
	r.bootHist = append(r.bootHist, r.boot)
}

func (r *modelRun) sourceContains(name string, file *modelFile) bool {
	spec := r.specs[name]

	return spec.Connection == file.ref.Connection &&
		(spec.Key != "" && spec.Key == file.setKey ||
			spec.Key == "" && strings.HasPrefix(file.setKey, spec.Prefix) && !strings.HasPrefix(path.Base(file.setKey), "."))
}

// chosen tells whether a source of the current sources contains the file.
func (r *modelRun) contained(file *modelFile) bool {
	return slices.ContainsFunc(r.current, func(name string) bool { return r.sourceContains(name, file) })
}

// ownerIsKey tells whether the first source that contains the file names it by its key.
func (r *modelRun) ownerIsKey(file *modelFile) bool {
	for _, name := range r.current {
		if r.sourceContains(name, file) {
			return r.specs[name].Key != ""
		}
	}

	return false
}

// pick finds the first version from ptr on that a state can be of: a Gone is of a version that is not visible; a state
// is of a version with its flag file (a pass reads the objects one after the other, so a state may hold a flag file
// that was put after the flag set file was read).
func pick(hist []histEntry, ptr int, event *flagsource.Event) (int, bool) {
	for i := ptr; i < len(hist); i++ {
		if event.Kind == flagsource.KindGone && !hist[i].visible ||
			event.Kind == flagsource.KindSet && string(event.Files[0].Bytes) == hist[i].flag {
			return i, true
		}
	}

	return 0, false
}

// short words an event for the log of the failure: its kind, the file, the version of its flag file and its rank.
func short(event *flagsource.Event) string {
	version := ""
	if len(event.Files) == 1 {
		version = strings.TrimSuffix(strings.TrimPrefix(
			strings.SplitN(string(event.Files[0].Bytes), "}", 2)[0], "f:\n  variations: {v: "), "}")
	}

	return fmt.Sprintf("<%d %s v%s r%d>", event.Kind, path.Base(event.Set.Key), version, event.Rank)
}

func (r *modelRun) observe(event *flagsource.Event) {
	r.t.Helper()

	if event.Kind != flagsource.KindPass {
		r.ops = append(r.ops, short(event))
	}

	switch event.Kind {
	case flagsource.KindSet, flagsource.KindGone:
		r.observeState(event)
	case flagsource.KindPass:
		r.observePass(event)
	case flagsource.KindUnreadable:
		// the consumer keeps the state that it has: what follows is not the same state twice
		if file := r.files[event.Set]; file != nil {
			file.lastKey = "unreadable"
		}
	default:
	}
}

// observeState checks a state or a Gone of a flag set file against its history.
func (r *modelRun) observeState(event *flagsource.Event) {
	r.t.Helper()

	if event.Set == flagsource.BootstrapRef() {
		r.observeBoot(event)

		return
	}

	file := r.files[event.Set]
	if file == nil {
		r.failf("an event for a flag set file that the model does not know: %s", event.Set)

		return
	}

	id, key := "", goneKey

	if event.Kind == flagsource.KindSet {
		if len(event.Files) != 1 {
			r.failf("a state of %s without its flag file", event.Set)

			return
		}

		id = string(event.Files[0].Bytes)
		key = fmt.Sprintf("%s|%d", id, event.Rank)
	}

	idx, ok := pick(file.hist, file.ptr, event)
	if !ok {
		r.failf("%s: a state that is older than the one before it, or was never there (kind %d, history %d, from %d)",
			event.Set, event.Kind, len(file.hist), file.ptr)

		return
	}

	file.ptr = idx

	if key == file.lastKey {
		r.failf("%s: the same state twice in a row (%q)", event.Set, key)
	}

	if event.Kind == flagsource.KindGone && file.id() != "" && file.clean && r.contained(file) {
		r.failf("%s: gone while its store has it and a source contains it", event.Set)
	}

	file.last, file.lastKey = id, key
}

// observePass checks that the end of a pass leaves out no flag set file that the consumer holds (it drops what the end
// of a pass does not list, unless the place of the file is incomplete).
func (r *modelRun) observePass(event *flagsource.Event) {
	for ref, file := range r.files {
		if file.last == "" || slices.Contains(event.Present, ref) ||
			slices.ContainsFunc(
				event.Incomplete,
				func(inc flagsource.Incomplete) bool { return inc.Scope.Contains(ref) },
			) {
			continue
		}

		r.failf("%s: the end of a pass leaves out a flag set file that the consumer holds", ref)
	}

	if r.bootLast != "" && !slices.Contains(event.Present, flagsource.BootstrapRef()) {
		r.failf("the end of a pass leaves out the bootstrap flag set")
	}
}

func (r *modelRun) observeBoot(event *flagsource.Event) {
	id, key := "", goneKey

	if event.Kind == flagsource.KindSet {
		match := bootName.FindSubmatch(event.Bytes)
		if match == nil {
			r.failf("the state of the bootstrap flag set has no name: %q", event.Bytes)

			return
		}

		id = string(match[1])
		key = fmt.Sprintf("%s|%d", id, event.Rank)
	}

	idx := slices.Index(r.bootHist[r.bootPtr:], id)
	if idx < 0 {
		r.failf("the bootstrap flag set: a state that is older than the one before it (%q)", id)

		return
	}

	r.bootPtr += idx

	if key == r.bootKey {
		r.failf("the bootstrap flag set: the same state twice in a row (%q)", key)
	}

	r.bootLast, r.bootKey = id, key
}

// settle runs the passes that the source wakes by itself, and reads what the source sent.
func (r *modelRun) settle() {
	synctest.Wait()

	for {
		select {
		case event := <-r.out:
			r.observe(&event)
		default:
			return
		}
	}
}

func (r *modelRun) tickOne() {
	ids := r.sched.ids()
	if len(ids) == 0 {
		return
	}

	r.sched.tick(ids[r.rnd.IntN(len(ids))])
}

// quiesce heals every store and ticks every lane until nothing changes any more.
func (r *modelRun) quiesce() {
	for _, st := range r.stores {
		st.fail(false)
		st.release()
	}

	for _, file := range r.files {
		file.clean = false
	}

	r.settle()

	for range 4 {
		for _, id := range r.sched.ids() {
			r.sched.tick(id)
		}

		r.settle()
	}
}

// check compares the last state of every file with its store.
func (r *modelRun) check() {
	r.t.Helper()

	for ref, file := range r.files {
		switch {
		case !file.setOn && r.ownerIsKey(file):
			// a source that names a flag set file by its key keeps the last state when the file is gone
		case !r.contained(file):
			assert.Empty(
				r.t,
				file.last,
				"%s: no source contains the file: gone; ops: %s",
				ref,
				strings.Join(r.ops, " "),
			)
		default:
			assert.Equal(r.t, file.id(), file.last, "%s: the consumer is not on what the store has; ops: %s", ref,
				strings.Join(r.ops, " "))
		}
	}

	assert.Equal(r.t, r.boot, r.bootLast, "the bootstrap flag set; ops: %s", strings.Join(r.ops, " "))
}

func newModelRun(t *testing.T, seed uint64) *modelRun {
	t.Helper()

	stores := map[string]*modelStore{
		"c":   newModelStore(map[string]string{}),
		connD: newModelStore(map[string]string{}),
	}

	run := &modelRun{
		t: t, bootHist: []string{""}, rnd: rand.New(rand.NewPCG(seed, 0x5eed)), sched: newTickScheduler(),
		stores: stores,
		out:    make(chan flagsource.Event, 1<<16), files: map[flagsource.Ref]*modelFile{},
		specs: map[string]polling.SourceSpec{
			"prefix":   {Connection: "c", Prefix: setsPrefix},
			"prefix-x": {Connection: "c", Prefix: setsPrefix + "sub/"},
			"key-x":    {Connection: "c", Key: modelXKey},
			"key-y":    {Connection: "c", Key: setsPrefix + "y.yaml"},
			"key-h":    {Connection: "c", Key: hiddenSetKey},
			"prefix-d": {Connection: connD, Prefix: otherPrefix},
		},
	}

	for _, spec := range []struct {
		connection, setKey, setBody, flagKey string
	}{
		{"c", modelXKey, setA, fileA},
		{"c", setsPrefix + "y.yaml", setB, fileB},
		{connD, otherSetKey, otherSet, otherFlagKey},
		{"c", hiddenSetKey, hiddenSet, hiddenFlagKey},
	} {
		file := &modelFile{
			ref: flagsource.Ref{Connection: spec.connection, Key: spec.setKey}, setKey: spec.setKey,
			setBody: spec.setBody, flagKey: spec.flagKey, flag: run.newFlag(), setOn: true,
		}
		run.files[file.ref] = file
		stores[spec.connection].put(spec.flagKey, file.flag)
		stores[spec.connection].put(spec.setKey, spec.setBody)
	}

	return run
}

func (r *modelRun) step(roll int) {
	files := make([]*modelFile, 0, len(r.files))
	for _, file := range r.files {
		files = append(files, file)
	}

	slices.SortFunc(files, func(a, b *modelFile) int { return strings.Compare(a.ref.String(), b.ref.String()) })

	file := files[r.rnd.IntN(len(files))]
	conn := []string{"c", connD}[r.rnd.IntN(2)]

	switch {
	case roll < 55:
		r.stepFiles(roll, file)
	case roll < 84:
		r.stepSources(roll)
	default:
		r.stepStores(roll, conn, files)
	}

	r.record()
}

// stepFiles changes or ticks.
func (r *modelRun) stepFiles(roll int, file *modelFile) {
	switch {
	case roll < 28:
		r.ops = append(r.ops, "tick")
		r.tickOne()
	case roll < 48:
		revert := r.rnd.IntN(2) == 0
		r.ops = append(r.ops, fmt.Sprintf("put(%s,revert=%v)", file.ref.Key, revert))
		r.putFlag(file, revert)
	default:
		r.ops = append(r.ops, "toggle("+file.ref.Key+")")
		r.toggleSet(file)
	}
}

// stepSources changes the sources and the flag set of the bootstrap file.
func (r *modelRun) stepSources(roll int) {
	switch {
	case roll < 72:
		names := r.randomSources()
		r.ops = append(r.ops, fmt.Sprintf("sources%v", names))
		r.setSources(names)
	case roll < 77:
		r.ops = append(r.ops, "rotate")

		if len(r.current) > 1 {
			r.setSources(append(slices.Clone(r.current[1:]), r.current[0]))
		}
	default:
		r.ops = append(r.ops, "default")
		r.setDefault()
	}
}

// stepStores makes a store late, releases it, fails it or heals it.
func (r *modelRun) stepStores(roll int, conn string, files []*modelFile) {
	switch {
	case roll < 90:
		r.ops = append(r.ops, "slow("+conn+")")
		r.store(conn).slow()
		r.unclean(conn, files)
	case roll < 94:
		r.ops = append(r.ops, "release("+conn+")")
		r.store(conn).release()
	case roll < 97:
		r.ops = append(r.ops, "fail("+conn+")")
		r.store(conn).fail(true)
		r.unclean(conn, files)
	default:
		r.ops = append(r.ops, "heal("+conn+")")
		r.store(conn).fail(false)
	}
}

// unclean marks the files of a connection that a late or failing store may answer wrongly about.
func (*modelRun) unclean(conn string, files []*modelFile) {
	for _, file := range files {
		file.clean = file.clean && file.ref.Connection != conn
	}
}

// runModel runs one seed.
func runModel(t *testing.T, seed uint64) {
	t.Helper()

	synctest.Test(t, func(t *testing.T) {
		run := newModelRun(t, seed)

		backends := map[string]polling.Backend{}
		for name, st := range run.stores {
			backends[name] = polling.Backend{Store: st, Lister: st}
		}

		names := run.randomSources()
		specs := make([]polling.SourceSpec, 0, len(names))

		for _, name := range names {
			specs = append(specs, run.specs[name])
		}

		src, err := polling.New(&polling.Config{
			Backends: backends, Sources: specs, Concurrency: 2, DisableJitter: true, Scheduler: run.sched,
		})
		require.NoError(t, err)

		run.src, run.current = src, names

		for _, file := range run.files {
			file.hist = []histEntry{run.version(file)}
		}

		run.ops = append(run.ops, fmt.Sprintf("start%v", names))

		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)

		go func() { done <- src.Run(ctx, run.out) }()

		run.settle()

		for range modelOps {
			run.step(run.rnd.IntN(100))
			run.settle()
		}

		run.quiesce()
		run.check()

		cancel()
		synctest.Wait()
		require.NoError(t, <-done)
	})
}

// modelSeeds is the number of seeds that the model runs: the default is fast; SEMAPHORE_MODEL_SEEDS runs more, up to
// modelMaxSeeds in one run (run again with SEMAPHORE_MODEL_SEED_START for the next seeds).
func modelSeeds() int {
	if value, ok := os.LookupEnv(modelSeedsEnv); ok {
		count, err := strconv.Atoi(value)
		if err == nil && count > 0 {
			return count
		}
	}

	return modelDefaultSeeds
}

// The reviewers found a stale state with these seeds on the earlier design.
func TestSource_Run_ModelSeedsOfTheReviews(t *testing.T) {
	t.Parallel()

	for _, seed := range []uint64{36, 37, 64} {
		t.Run("seed "+strconv.FormatUint(seed, 10), func(t *testing.T) {
			t.Parallel()
			runModel(t, seed)
		})
	}
}

func TestSource_Run_Model(t *testing.T) {
	t.Parallel()

	runSeeds(t, modelSeeds(), runModel)
}

// modelSeedStart is the first seed: SEMAPHORE_MODEL_SEED_START moves a long run along the seeds.
func modelSeedStart() uint64 {
	value, ok := os.LookupEnv("SEMAPHORE_MODEL_SEED_START")
	if !ok {
		return 1
	}

	start, err := strconv.ParseUint(value, 10, 64)
	if err != nil || start == 0 {
		return 1
	}

	return start
}

// modelMaxSeeds is the most seeds that one run takes: the seeds are parallel subtests that wait for a CPU, so a long
// run goes through the seeds in runs of this size, SEMAPHORE_MODEL_SEED_START moving each run along (see the comment of
// modelSeeds), and no run holds more of them alive than the memory takes.
const modelMaxSeeds = 4000

// runSeeds runs count seeds (at most modelMaxSeeds) from the first seed on, in parallel.
func runSeeds(t *testing.T, count int, run func(t *testing.T, seed uint64)) {
	t.Helper()

	first := modelSeedStart()

	for idx := range min(count, modelMaxSeeds) {
		seed := first + uint64(idx)

		t.Run("seed "+strconv.FormatUint(seed, 10), func(t *testing.T) {
			t.Parallel()
			run(t, seed)
		})
	}
}
