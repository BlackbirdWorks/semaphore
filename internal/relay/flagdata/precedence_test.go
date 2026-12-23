package flagdata_test

import (
	"context"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

const (
	connA = "bucket-a"
	connB = "bucket-b"

	keyShared = "key-a"
	nameTeam  = "team-a"
	textDown  = "down"
	dirSets   = "flagsets/"
)

// flakyStore is a bucket whose listing can be made to fail.
type flakyStore struct {
	*chainStore

	broken map[string]bool
	mu     sync.Mutex
	down   atomic.Bool
}

// twoBuckets is a change source on two buckets, in the order the bootstrap file lists them, and a consumer.
type twoBuckets struct {
	src    *polling.Source
	cons   *flagdata.Consumer
	rec    *recorder
	stores map[string]*flakyStore
	clk    *fakeClock
}

// Get fails for the keys that were made unreadable, as a store that has a bad moment.
func (s *flakyStore) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	s.mu.Lock()
	broken := s.broken[req.Key]
	s.mu.Unlock()

	if broken {
		return objectstore.Object{}, &objectstore.FetchError{
			Err: io.ErrUnexpectedEOF, Reason: textDown, Retryable: true,
		}
	}

	return s.chainStore.Get(ctx, req)
}

func (s *flakyStore) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	if s.down.Load() {
		return objectstore.ListPage{}, &objectstore.FetchError{
			Err: objectstore.ErrNotFound, Reason: textDown, Retryable: true,
		}
	}

	return s.chainStore.List(ctx, req)
}

// breakKey makes the read of the key fail (or work again).
func (s *flakyStore) breakKey(key string, broken bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.broken == nil {
		s.broken = map[string]bool{}
	}

	s.broken[key] = broken
}

func newTwoBuckets(
	t *testing.T,
	order []string,
	files map[string]map[string]string,
	def *flagsource.SetFile,
) *twoBuckets {
	t.Helper()

	clk := newFakeClock()
	stores := map[string]*flakyStore{}
	backends := map[string]polling.Backend{}

	for _, conn := range []string{connA, connB} {
		stores[conn] = &flakyStore{chainStore: newChainStore(files[conn])}
		backends[conn] = polling.Backend{Store: stores[conn], Lister: stores[conn]}
	}

	cfg := &polling.Config{Backends: backends, Now: clk.Now, Concurrency: 4, Default: def}

	for _, conn := range order {
		cfg.Sources = append(cfg.Sources, polling.SourceSpec{Connection: conn, Prefix: dirSets})
	}

	src, err := polling.New(cfg)
	require.NoError(t, err)

	rec := &recorder{}

	return &twoBuckets{
		src: src, rec: rec, stores: stores, clk: clk,
		cons: flagdata.New(&flagdata.Config{Applier: rec, Now: clk.Now}),
	}
}

// pass runs one pass and hands the events to the consumer.
func (b *twoBuckets) pass(t *testing.T) {
	t.Helper()

	out := make(chan flagsource.Event, 1000)
	//nolint:errcheck // test checks concurrency or faults; return error not under test
	_ = b.src.Poll(t.Context(), out)

	close(out)

	for event := range out {
		b.cons.Handle(t.Context(), &event)
	}
}

// owners maps the flag set names that the last generation serves to their API keys.
func owners(t *testing.T, rec *recorder) map[string][]string {
	t.Helper()

	all := rec.all()
	out := map[string][]string{}

	if len(all) == 0 {
		return out
	}

	last := all[len(all)-1]

	for name := range last.Objects {
		obj := last.Objects[name]
		if obj.Kind != flagspec.KindFlagSets {
			continue
		}

		doc, _, err := flagspec.UnmarshalFlagSet(obj.Bytes)
		require.NoError(t, err)

		for _, set := range doc.FlagSets {
			out[set.Name] = set.APIKeys
		}
	}

	return out
}

func teamFiles(name, key, flagKey string, value int) map[string]string {
	return map[string]string{
		dirSets + name + ".yaml":     "apiKeys: [" + key + "]\nflags:\n  - {key: flags/" + flagKey + ".yaml}\n",
		"flags/" + flagKey + ".yaml": flagFile(value),
	}
}

func merged(parts ...map[string]string) map[string]string {
	out := map[string]string{}

	for _, part := range parts {
		maps.Copy(out, part)
	}

	return out
}

func problemOf(status *flagdata.Status, conn, key string) (flagdata.Problem, bool) {
	for _, p := range status.Invalid {
		if p.File == conn+"/"+key {
			return p, true
		}
	}

	return flagdata.Problem{}, false
}

// The two sequences of the review: a file of bucket B that claims the API key of team A. The earlier source wins on a
// fresh consumer and on a long-running one alike.
func TestConsumer_SourcePrecedence_PlantedKey(t *testing.T) {
	t.Parallel()

	teamA := merged(teamFiles(nameTeam, keyShared, "a", 1))
	planted := merged(teamFiles("planted", keyShared, "p", 2))

	tests := []struct {
		start       map[string]map[string]string
		add         map[string]map[string]string
		name        string
		wantServed  string
		wantInvalid string
		order       []string
	}{
		{
			name: "fresh consumer, both files there from the start", order: []string{connA, connB},
			start:      map[string]map[string]string{connA: teamA, connB: planted},
			wantServed: nameTeam, wantInvalid: connB + "/flagsets/planted.yaml",
		},
		{
			name: "long running consumer, the file is planted later", order: []string{connA, connB},
			start:      map[string]map[string]string{connA: teamA},
			add:        map[string]map[string]string{connB: planted},
			wantServed: nameTeam, wantInvalid: connB + "/flagsets/planted.yaml",
		},
		{
			name: "the earlier source is bucket B: B wins", order: []string{connB, connA},
			start:      map[string]map[string]string{connA: teamA, connB: planted},
			wantServed: "planted", wantInvalid: connA + "/flagsets/team-a.yaml",
		},
		{
			name: "the holder is in the later source and loses at once", order: []string{connA, connB},
			start:      map[string]map[string]string{connB: planted},
			add:        map[string]map[string]string{connA: teamA},
			wantServed: nameTeam, wantInvalid: connB + "/flagsets/planted.yaml",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newTwoBuckets(t, tt.order, tt.start, nil)
			rig.pass(t)

			for conn, files := range tt.add {
				for key, body := range files {
					rig.stores[conn].put(key, body)
				}
			}

			rig.pass(t)

			got := owners(t, rig.rec)
			assert.Equal(t, map[string][]string{tt.wantServed: {keyShared}}, got)

			status := rig.cons.Status()

			var reasons []string

			for _, p := range status.Invalid {
				if p.File == tt.wantInvalid {
					reasons = append(reasons, p.Reason)
				}
			}

			require.Len(t, reasons, 1, "the file of the later source is listed as invalid")
			assert.Contains(t, reasons[0], "in an earlier source")
			assert.NotContains(t, reasons[0], keyShared, "the API key is redacted")
		})
	}
}

// The stub of the earlier source wins: the flag file of team A is missing, B plants its key, and the key stays with A.
func TestConsumer_SourcePrecedence_StubOfTheEarlierSourceWins(t *testing.T) {
	t.Parallel()

	setA := map[string]string{"flagsets/team-a.yaml": teamFiles(nameTeam, keyShared, "a", 1)["flagsets/team-a.yaml"]}
	planted := teamFiles("planted", keyShared, "p", 2)

	rig := newTwoBuckets(t, []string{connA, connB}, map[string]map[string]string{connA: setA, connB: planted}, nil)
	rig.pass(t)
	assert.Empty(t, owners(t, rig.rec), "A has nothing to serve and holds the key: nobody serves it")

	status := rig.cons.Status()
	_, plantedInvalid := problemOf(&status, connB, "flagsets/planted.yaml")
	assert.True(t, plantedInvalid)

	rig.stores[connA].put("flags/a.yaml", flagFile(1))

	// a flag file that was missing is asked for again after a few passes
	for range 4 {
		rig.pass(t)
	}

	assert.Equal(t, map[string][]string{nameTeam: {keyShared}}, owners(t, rig.rec))
}

// An earlier source that cannot be listed keeps what it holds: the later source takes nothing.
func TestConsumer_SourcePrecedence_IncompleteEarlierSourceHoldsItsClaims(t *testing.T) {
	t.Parallel()

	rig := newTwoBuckets(t, []string{connA, connB}, map[string]map[string]string{
		connA: teamFiles(nameTeam, keyShared, "a", 1),
	}, nil)
	rig.pass(t)

	rig.stores[connA].down.Store(true)
	rig.stores[connB].put("flagsets/planted.yaml", teamFiles("planted", keyShared, "p", 2)["flagsets/planted.yaml"])
	rig.stores[connB].put("flags/p.yaml", flagFile(2))
	rig.clk.Advance(100 * time.Hour)
	rig.pass(t)
	rig.pass(t)

	assert.Equal(t, map[string][]string{nameTeam: {keyShared}}, owners(t, rig.rec))

	status := rig.cons.Status()
	require.Len(t, status.Incomplete, 1)

	rig.stores[connA].down.Store(false)
	rig.pass(t)

	assert.Equal(t, map[string][]string{nameTeam: {keyShared}}, owners(t, rig.rec))
}

// A flag set name and a public flag key are claims too, and so is the default flag set against any file.
func TestConsumer_SourcePrecedence_NamesPublicKeysAndDefault(t *testing.T) {
	t.Parallel()

	publicSet := func(name string) map[string]string {
		return map[string]string{
			dirSets + name + ".yaml":  "name: shared-name\npublic: true\nflags:\n  - {key: flags/" + name + ".yaml}\n",
			"flags/" + name + ".yaml": flagFile(1),
		}
	}

	tests := []struct {
		files      map[string]map[string]string
		def        *flagsource.SetFile
		name       string
		wantLost   string
		wantServed []string
	}{
		{
			name: "the flag set name",
			files: map[string]map[string]string{
				connA: teamFiles("x", "ka", "a", 1),
				connB: teamFiles("y", "kb", "b", 1),
			},
			wantServed: []string{"x"},
			wantLost:   connB + "/flagsets/y.yaml",
		},
		{
			name:       "public flag keys",
			files:      map[string]map[string]string{connA: publicSet("p1"), connB: publicSet("p2")},
			wantServed: []string{"shared-name"}, wantLost: connB + "/flagsets/p2.yaml",
		},
		{
			name:  "the default flag set against a file",
			files: map[string]map[string]string{connA: merged(teamFiles("x", keyShared, "a", 1)), connB: nil},
			def: &flagsource.SetFile{
				Name:    "default",
				APIKeys: []string{keyShared},
				Flags:   []flagsource.Entry{{Connection: connA, Key: "flags/a.yaml"}},
			},
			wantServed: []string{"default"}, wantLost: connA + "/flagsets/x.yaml",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			if tt.name == "the flag set name" {
				// both claim the same name through the file name
				tt.files[connA]["flagsets/x.yaml"] = "name: same\napiKeys: [ka]\nflags:\n  - {key: flags/a.yaml}\n"
				tt.files[connB]["flagsets/y.yaml"] = "name: same\napiKeys: [kb]\nflags:\n  - {key: flags/b.yaml}\n"
				tt.wantServed = []string{"same"}
			}

			rig := newTwoBuckets(t, []string{connA, connB}, tt.files, tt.def)
			rig.pass(t)

			var got []string
			for name := range owners(t, rig.rec) {
				got = append(got, name)
			}

			slices.Sort(got)
			assert.Equal(t, tt.wantServed, got)

			status := rig.cons.Status()
			conn, key, _ := strings.Cut(tt.wantLost, "/")
			prob, lost := problemOf(&status, conn, key)
			require.True(t, lost, "%v", status.Invalid)
			assert.Contains(t, prob.Reason, "in an earlier source")
		})
	}
}

// Any two consumers that end with the same store state have the same owners for every claim, whatever the order of the
// events, the start time or the history: the proof that the replicas agree. Files of one source and files of several
// compete for the same keys, and the order alone decides.
func TestConsumer_ClaimsAreTheSameOnEveryReplica(t *testing.T) {
	t.Parallel()

	file := func(rank int, key, name, apiKeys string) flagsource.Event {
		event := setEvent(key, "name: "+name+"\napiKeys: ["+apiKeys+"]\nflags:\n  - {key: flags/"+name+".yaml}\n",
			map[string]string{"flags/" + name + ".yaml": flagFile(rank)})
		event.Rank = rank

		return event
	}

	events := []flagsource.Event{
		file(1, "a/one.yaml", "one", "k1"),
		file(2, "b/two.yaml", "two", "k1"),
		file(3, "c/three.yaml", "three", "k1, k3"),
		file(2, "b/four.yaml", "four", "k2"),
		file(1, "a/five.yaml", "five", "k2"),
		file(2, "b/aaa.yaml", "six", "k2, k4"),
		file(2, "b/zzz.yaml", "seven", "k4"),
		file(3, "c/eight.yaml", "one", "k5"),
	}

	refs := make([]string, len(events))
	for i := range events {
		refs[i] = events[i].Set.Key
	}

	run := func(batches [][]int) map[string][]string {
		rig := newRig(t)

		for _, batch := range batches {
			for _, idx := range batch {
				rig.feed(events[idx])
			}

			rig.feed(pass(refs...))
		}

		return owners(t, rig.rec)
	}

	// by hand: k1 goes to a/one.yaml; k2 to a/five.yaml; k3 and k5 to their files unless the file lost a name or a key;
	// "six" and "seven" share k4 and "six" comes first by its key but has lost k2 to a/five.yaml, so it is invalid
	// whole, and "seven" has k4; "eight" has the name "one", which a/one.yaml has
	want := map[string][]string{"one": {"k1"}, "five": {"k2"}, "seven": {"k4"}}

	orders := [][]int{
		{0, 1, 2, 3, 4, 5, 6, 7}, {7, 6, 5, 4, 3, 2, 1, 0}, {3, 1, 6, 0, 2, 7, 5, 4}, {4, 5, 1, 7, 0, 3, 2, 6},
		{2, 7, 3, 4, 1, 0, 6, 5}, {5, 0, 6, 2, 4, 7, 1, 3},
	}

	for _, order := range orders {
		assert.Equal(t, want, run([][]int{order}), "one pass, order %v", order)
		assert.Equal(t, want, run([][]int{order[:3], order[3:5], order[5:]}), "three passes, order %v", order)

		single := make([][]int, len(order))
		for i, idx := range order {
			single[i] = []int{idx}
		}

		assert.Equal(t, want, run(single), "a pass after each file, order %v", order)
	}
}

// A replica that ran through a history (a rival that came and went, a file renamed, a key moved) and a replica that
// starts on the final store state own the same claims.
func TestConsumer_LongRunningAndFreshReplicasAgree(t *testing.T) {
	t.Parallel()

	final := map[string]map[string]string{
		connA: merged(teamFiles(nameTeam, keyShared, "a", 1), teamFiles("team-c", "key-c", "c", 3)),
		connB: merged(teamFiles("team-b", "key-b", "b", 2), teamFiles("rival", keyShared, "r", 4)),
	}

	long := newTwoBuckets(
		t,
		[]string{connA, connB},
		map[string]map[string]string{connB: teamFiles("squat", keyShared, "s", 9)},
		nil,
	)
	long.pass(t)

	// the history: team A arrives, a rival in the same bucket comes and goes, a file is renamed, and a day passes
	for key, body := range teamFiles(nameTeam, keyShared, "a", 1) {
		long.stores[connA].put(key, body)
	}

	long.pass(t)
	long.stores[connA].put("flagsets/zeta.yaml", "name: zeta\napiKeys: ["+keyShared+"]\n")
	long.clk.Advance(48 * time.Hour)
	long.pass(t)
	long.stores[connA].remove("flagsets/zeta.yaml")
	long.stores[connB].remove("flagsets/squat.yaml")
	long.stores[connB].remove("flags/s.yaml")

	for conn, files := range final {
		for key, body := range files {
			long.stores[conn].put(key, body)
		}
	}

	for range 4 {
		long.pass(t)
	}

	fresh := newTwoBuckets(t, []string{connA, connB}, final, nil)
	fresh.clk.Advance(1000 * time.Hour)

	for range 4 {
		fresh.pass(t)
	}

	assert.Equal(t, owners(t, fresh.rec), owners(t, long.rec))
	assert.Equal(
		t,
		map[string][]string{nameTeam: {keyShared}, "team-b": {"key-b"}, "team-c": {"key-c"}},
		owners(t, fresh.rec),
	)

	longStatus, freshStatus := long.cons.Status(), fresh.cons.Status()
	assert.Equal(t, freshStatus.ContentChecksum, longStatus.ContentChecksum)
	assert.Equal(t, freshStatus.Invalid, longStatus.Invalid)
}

func TestConsumer_SourcePrecedence_ReasonNamesNoKey(t *testing.T) {
	t.Parallel()

	rig := newRig(t)
	dupKey := testsecret.Decode("c2VjcmV0LWtleS0x")

	first := setEvent("a/one.yaml", "name: one\napiKeys: ["+dupKey+"]\nflags:\n  - {key: flags/one.yaml}\n",
		map[string]string{"flags/one.yaml": flagFile(1)})
	first.Rank = 1

	second := setEvent("b/two.yaml", "name: two\napiKeys: ["+dupKey+"]\nflags:\n  - {key: flags/two.yaml}\n",
		map[string]string{"flags/two.yaml": flagFile(2)})
	second.Rank = 2

	rig.feed(first, second, pass("a/one.yaml", "b/two.yaml"))

	status := rig.cons.Status()
	prob, lost := problemOf(&status, connSrc, "b/two.yaml")
	require.True(t, lost)
	assert.Contains(t, prob.Reason, "an API key")
	assert.NotContains(t, prob.Reason, dupKey)
	assert.NotContains(t, prob.Reason, "sha256")
	assert.NotContains(t, prob.Reason, flagspec.ChecksumOf([]byte(dupKey)).Value[:8])
	assert.Contains(t, prob.Reason, "is claimed by "+connSrc+"/a/one.yaml in an earlier source")
}

// Two flag set files of ONE source claim the same API key and the earlier one was never served and cannot be read now
// (the same rule as for two sources: the owner said to ignore a file that cannot be read). The later file serves the
// key meanwhile, with no window in which the key is unserved; when the earlier file can be read, "first wins" applies
// and the key moves to it. Each file gets one event for each state.
func TestConsumer_SourcePrecedence_AnUnreadableEarlierFileOfOneSourceDoesNotHoldTheKey(t *testing.T) {
	t.Parallel()

	const earlier, later = dirSets + "aaa.yaml", dirSets + "bbb.yaml"

	files := map[string]map[string]string{connA: merged(
		teamFiles("aaa", keyShared, "a", 1), teamFiles("bbb", keyShared, "b", 2),
	)}
	rig := newTwoBuckets(t, []string{connA}, files, nil)
	rig.stores[connA].breakKey(earlier, true)

	type told struct {
		key  string
		kind flagsource.Kind
	}

	setEvents := func() map[told]int {
		out := make(chan flagsource.Event, 1000)
		//nolint:errcheck // test checks concurrency or faults; return error not under test
		_ = rig.src.Poll(t.Context(), out)

		close(out)

		got := map[told]int{}

		for event := range out {
			if event.Kind != flagsource.KindPass {
				got[told{event.Set.Key, event.Kind}]++
			}

			rig.cons.Handle(t.Context(), &event)
		}

		return got
	}

	assert.Equal(t, map[told]int{{earlier, flagsource.KindUnreadable}: 1, {later, flagsource.KindSet}: 1}, setEvents(),
		"one event each")
	assert.Equal(t, map[string][]string{"bbb": {keyShared}}, owners(t, rig.rec), "the later file serves the key")

	status := rig.cons.Status()
	problem, listed := problemOf(&status, connA, earlier)
	require.True(t, listed, "the unreadable file is a problem of its own")
	assert.Equal(t, flagdata.ProblemUnreadable, problem.Kind)

	assert.Empty(t, setEvents(), "the same state is told once")
	assert.Equal(t, map[string][]string{"bbb": {keyShared}}, owners(t, rig.rec))

	rig.stores[connA].breakKey(earlier, false)

	assert.Equal(t, map[told]int{{earlier, flagsource.KindSet}: 1}, setEvents(), "the healed file is told once")
	assert.Equal(t, map[string][]string{"aaa": {keyShared}}, owners(t, rig.rec), "first wins once it can be read")

	// no generation left the key without an owner
	for i, content := range rig.rec.all() {
		var serving int

		for name := range content.Objects {
			if content.Objects[name].Kind == flagspec.KindFlagSets {
				serving++
			}
		}

		assert.Equal(t, 1, serving, "generation %d serves the key", i)
	}
}
