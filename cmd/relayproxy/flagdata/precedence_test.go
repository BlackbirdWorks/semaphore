package flagdata_test

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagdata"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
	"github.com/blackbirdworks/semaphore/cmdhelpers/cmdlog"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

const (
	connA = "bucket-a"
	connB = "bucket-b"

	setTeam   = "flagsets/team.yaml"
	keyShared = "key-a"
)

// flakyStore is a bucket whose listing can be made to fail.
type flakyStore struct {
	*chainStore

	down atomic.Bool
}

func (s *flakyStore) List(ctx context.Context, req manifestreader.ListRequest) (manifestreader.ListPage, error) {
	if s.down.Load() {
		return manifestreader.ListPage{}, &manifestreader.FetchError{
			Err: manifestreader.ErrNotFound, Reason: "down", Retryable: true,
		}
	}

	return s.chainStore.List(ctx, req)
}

// twoBuckets is a change source on two buckets, in the order the bootstrap file lists them, and a consumer.
type twoBuckets struct {
	src    *polling.Source
	cons   *flagdata.Consumer
	rec    *recorder
	stores map[string]*flakyStore
	clk    *fakeClock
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
		cfg.Sources = append(cfg.Sources, polling.SourceSpec{Connection: conn, Prefix: "flagsets/"})
	}

	src, err := polling.New(cfg)
	require.NoError(t, err)

	rec := &recorder{}

	return &twoBuckets{
		src: src, rec: rec, stores: stores, clk: clk,
		cons: flagdata.New(&flagdata.Config{Applier: rec, Now: clk.Now, ClaimGrace: grace}),
	}
}

// pass runs one pass and hands the events to the consumer.
func (b *twoBuckets) pass(t *testing.T) {
	t.Helper()

	out := make(chan flagsource.Event, 1000)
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

	for _, obj := range all[len(all)-1].Objects {
		if obj.Kind != controlplane.KindFlagSets {
			continue
		}

		doc, _, err := controlplane.UnmarshalFlagSet(obj.Bytes)
		require.NoError(t, err)

		for _, set := range doc.FlagSets {
			out[set.Name] = set.APIKeys
		}
	}

	return out
}

func teamFiles(name, key, flagKey string, value int) map[string]string {
	return map[string]string{
		"flagsets/" + name + ".yaml": "apiKeys: [" + key + "]\nflags:\n  - {key: flags/" + flagKey + ".yaml}\n",
		"flags/" + flagKey + ".yaml": flagFile(value),
	}
}

func merged(parts ...map[string]string) map[string]string {
	out := map[string]string{}

	for _, part := range parts {
		for key, body := range part {
			out[key] = body
		}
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

	teamA := merged(teamFiles("team-a", keyShared, "a", 1))
	planted := merged(teamFiles("planted", keyShared, "p", 2))

	tests := []struct {
		name        string
		order       []string
		start       map[string]map[string]string
		add         map[string]map[string]string
		wantServed  string
		wantInvalid string
	}{
		{
			name: "fresh consumer, both files there from the start", order: []string{connA, connB},
			start:      map[string]map[string]string{connA: teamA, connB: planted},
			wantServed: "team-a", wantInvalid: connB + "/flagsets/planted.yaml",
		},
		{
			name: "long running consumer, the file is planted later", order: []string{connA, connB},
			start:      map[string]map[string]string{connA: teamA},
			add:        map[string]map[string]string{connB: planted},
			wantServed: "team-a", wantInvalid: connB + "/flagsets/planted.yaml",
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
			wantServed: "team-a", wantInvalid: connB + "/flagsets/planted.yaml",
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
			assert.Empty(t, status.Contested, "a contest with a winner is no contest")
		})
	}
}

// The stub of the earlier source wins: the flag file of team A is missing, B plants its key, and the key stays with A.
func TestConsumer_SourcePrecedence_StubOfTheEarlierSourceWins(t *testing.T) {
	t.Parallel()

	setA := map[string]string{"flagsets/team-a.yaml": teamFiles("team-a", keyShared, "a", 1)["flagsets/team-a.yaml"]}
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

	assert.Equal(t, map[string][]string{"team-a": {keyShared}}, owners(t, rig.rec))
}

// An earlier source that cannot be listed keeps what it holds: the later source takes nothing.
func TestConsumer_SourcePrecedence_IncompleteEarlierSourceHoldsItsClaims(t *testing.T) {
	t.Parallel()

	rig := newTwoBuckets(t, []string{connA, connB}, map[string]map[string]string{
		connA: teamFiles("team-a", keyShared, "a", 1),
	}, nil)
	rig.pass(t)

	rig.stores[connA].down.Store(true)
	rig.stores[connB].put("flagsets/planted.yaml", teamFiles("planted", keyShared, "p", 2)["flagsets/planted.yaml"])
	rig.stores[connB].put("flags/p.yaml", flagFile(2))
	rig.clk.Advance(10 * grace)
	rig.pass(t)
	rig.pass(t)

	assert.Equal(t, map[string][]string{"team-a": {keyShared}}, owners(t, rig.rec))

	status := rig.cons.Status()
	require.Len(t, status.Incomplete, 1)

	rig.stores[connA].down.Store(false)
	rig.pass(t)

	assert.Equal(t, map[string][]string{"team-a": {keyShared}}, owners(t, rig.rec))
}

// A flag set name and a public flag key are claims too, and so is the default flag set against any file.
func TestConsumer_SourcePrecedence_NamesPublicKeysAndDefault(t *testing.T) {
	t.Parallel()

	publicSet := func(name string) map[string]string {
		return map[string]string{
			"flagsets/" + name + ".yaml": "name: shared-name\nflags:\n  - {key: flags/" + name + ".yaml}\n",
			"flags/" + name + ".yaml":    flagFile(1),
		}
	}

	tests := []struct {
		files      map[string]map[string]string
		def        *flagsource.SetFile
		name       string
		wantServed []string
		wantLost   string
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
			assert.Empty(t, status.Contested)
		})
	}
}

// Two consumers that are fed the same final state in different orders reach the same owners: the proof that the
// replicas agree.
func TestConsumer_SourcePrecedence_ReplicasAgree(t *testing.T) {
	t.Parallel()

	ranked := func(rank int, key, name, apiKey string) flagsource.Event {
		event := setEvent(key, "name: "+name+"\napiKeys: ["+apiKey+"]\nflags:\n  - {key: flags/"+name+".yaml}\n",
			map[string]string{"flags/" + name + ".yaml": flagFile(rank)})
		event.Rank = rank

		return event
	}

	events := []flagsource.Event{
		ranked(1, "a/one.yaml", "one", "k1"),
		ranked(2, "b/two.yaml", "two", "k1"),
		ranked(3, "c/three.yaml", "three", "k1"),
		ranked(2, "b/four.yaml", "four", "k2"),
		ranked(1, "a/five.yaml", "five", "k2"),
	}
	end := pass("a/one.yaml", "b/two.yaml", "c/three.yaml", "b/four.yaml", "a/five.yaml")

	run := func(batches [][]int) map[string][]string {
		rig := newRig(t)

		for _, batch := range batches {
			for _, idx := range batch {
				rig.feed(events[idx])
			}

			rig.feed(end)
		}

		return owners(t, rig.rec)
	}

	want := map[string][]string{"one": {"k1"}, "five": {"k2"}}

	for _, batches := range [][][]int{
		{{0, 1, 2, 3, 4}},
		{{4, 3, 2, 1, 0}},
		{{2, 1}, {0, 3}, {4}},
		{{1, 3}, {2}, {4, 0}},
		{{3, 2, 1, 0, 4}},
		{{2}, {1}, {3}, {0}, {4}},
	} {
		assert.Equal(t, want, run(batches), "batches %v", batches)
	}
}

func TestConsumer_SourcePrecedence_ReasonNamesNoKey(t *testing.T) {
	t.Parallel()

	rig := newRig(t)

	first := setEvent("a/one.yaml", "name: one\napiKeys: [secret-key-1]\nflags:\n  - {key: flags/one.yaml}\n",
		map[string]string{"flags/one.yaml": flagFile(1)})
	first.Rank = 1

	second := setEvent("b/two.yaml", "name: two\napiKeys: [secret-key-1]\nflags:\n  - {key: flags/two.yaml}\n",
		map[string]string{"flags/two.yaml": flagFile(2)})
	second.Rank = 2

	rig.feed(first, second, pass("a/one.yaml", "b/two.yaml"))

	status := rig.cons.Status()
	prob, lost := problemOf(&status, connSrc, "b/two.yaml")
	require.True(t, lost)
	assert.Contains(t, prob.Reason, cmdlog.RedactedValue)
	assert.NotContains(t, prob.Reason, "secret-key-1")
	assert.Contains(t, prob.Reason, "is claimed by "+connSrc+"/a/one.yaml in an earlier source")
}
