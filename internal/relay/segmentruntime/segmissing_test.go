package segmentruntime_test

import (
	"context"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

const (
	missStrict  = "strict"
	missLenient = "lenient"
	missKeyed   = "keyed"
	ruleLenient = "    missingKey: notMember\n"
	ruleStrict  = "    missingKey: unknown\n"
)

// ruleStore is a store that answers each segment by the missing key rule that its definition was bound with, as the
// providers do, and counts its calls: one call is one round trip.
type ruleStore struct {
	segment.NoCapabilities

	held  map[string][]string // the segments that exist, with their members
	rules map[string]segment.MissingKey
	// closeErr is the error of Close.
	closeErr error
	mu       sync.Mutex
	calls    atomic.Int32
	// closes counts Close: the runtime does not own the client of a connection, so it must never be called.
	closes atomic.Int32
}

// Close counts the call; a store that is closed while the runtime still serves it is a defect of the runtime.
func (s *ruleStore) Close() error {
	s.closes.Add(1)

	return s.closeErr
}

func newRuleStore(held map[string][]string) *ruleStore {
	return &ruleStore{held: held, rules: map[string]segment.MissingKey{}}
}

func (s *ruleStore) Contains(_ context.Context, lookups []segment.Lookup) error {
	s.calls.Add(1)

	s.mu.Lock()
	defer s.mu.Unlock()

	for i := range lookups {
		members, exists := s.held[lookups[i].Segment]

		switch {
		case slices.Contains(members, lookups[i].ID):
			lookups[i].State = segment.Member
		case exists, s.rules[lookups[i].Segment] != segment.MissingUnknown:
			lookups[i].State = segment.NotMember
		default:
			lookups[i].State = segment.Unknown
		}
	}

	return nil
}

// ruleBinder binds every definition of the connection to one ruleStore and records the rule of each.
type ruleBinder struct {
	store *ruleStore
	binds atomic.Int32
}

func (b *ruleBinder) Bind(_ string, defs []segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	b.binds.Add(1)

	b.store.mu.Lock()
	defer b.store.mu.Unlock()

	for i := range defs {
		b.store.rules[defs[i].Name] = defs[i].Missing
	}

	return &segmentruntime.Binding{Provider: b.store}, nil
}

func missDoc(segs ...string) string { return segHeader + strings.Join(segs, "") }

func missSeg(name, extra string) string {
	return "  - name: " + name + "\n    connection: audiences\n    mode: lookup\n" + extra
}

func lookupAll(t *testing.T, view *segmentruntime.View, names ...string) []segment.State {
	t.Helper()

	lookups := make([]segment.Lookup, len(names))
	for i, name := range names {
		lookups[i] = segment.Lookup{Segment: name, ID: memberAlice}
	}

	require.NoError(t, view.Contains(t.Context(), lookups))

	out := make([]segment.State, len(lookups))
	for i := range lookups {
		out[i] = lookups[i].State
	}

	return out
}

// The segments of one file on one connection are one group and one round trip, whatever their missingKey: each segment
// is answered by its own rule from the one call.
func TestMixedMissingKeyIsOneRoundTrip(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		doc   string
		names []string
		held  map[string][]string
		want  []segment.State
	}{
		{
			name: "two segments, both absent",
			doc: missDoc(
				missSeg(missLenient, ruleLenient), missSeg(missStrict, ruleStrict),
			),
			names: []string{missLenient, missStrict},
			held:  map[string][]string{},
			want:  []segment.State{segment.NotMember, segment.Unknown},
		},
		{
			name: "five segments of both layouts, mixed",
			doc: missDoc(
				missSeg(missLenient, ruleLenient),
				missSeg(missStrict, ruleStrict),
				missSeg("plain", ""),
				missSeg(missKeyed, "    layout: keys\n    missingKey: unknown\n"),
				missSeg("held", "    layout: set\n    missingKey: unknown\n"),
			),
			names: []string{missLenient, missStrict, "plain", missKeyed, "held"},
			held:  map[string][]string{"held": {memberAlice}, missKeyed: {memberAlice}},
			want: []segment.State{
				segment.NotMember, segment.Unknown, segment.NotMember, segment.Member, segment.Member,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newRuleStore(tt.held)
			binder := &ruleBinder{store: store}
			builder := viewBuilderWith(t, &segmentruntime.Env{Binder: binder})
			view := buildAndCommit(t, builder, viewContent(t, tt.doc)).Runtime.FlagSets["a"].Segments.View

			assert.Equal(t, tt.want, lookupAll(t, view, tt.names...))
			assert.Equal(t, int32(1), store.calls.Load(), "round trips of the cold evaluation")
			assert.Equal(t, int32(1), binder.binds.Load(), "one binding for the file")
		})
	}
}

// A reload that changes the missingKey of one segment gives that segment an empty cache: the next answer follows the
// new rule without waiting for the time to live. The neighbour and a reload that changes nothing keep their caches.
func TestReloadOfMissingKeyAnswersByTheNewRule(t *testing.T) {
	t.Parallel()

	doc := func(rule string) string {
		return missDoc(missSeg(missLenient, rule), missSeg("neighbour", ruleStrict))
	}

	tests := []struct {
		name          string
		first, second string
		want          [2][]segment.State // the answers before and after the reload
		wantCalls     [3]int32           // calls of the first evaluation, of the second one, and after the reload
	}{
		{
			name: "notMember to unknown", first: ruleLenient, second: ruleStrict,
			want:      [2][]segment.State{{segment.NotMember, segment.Member}, {segment.Unknown, segment.Member}},
			wantCalls: [3]int32{1, 1, 2},
		},
		{
			name: "unknown to notMember", first: ruleStrict, second: ruleLenient,
			want:      [2][]segment.State{{segment.Unknown, segment.Member}, {segment.NotMember, segment.Member}},
			wantCalls: [3]int32{1, 2, 3}, // an Unknown answer is not cached: it is asked again
		},
		{
			name: "a reload that changes nothing", first: ruleLenient, second: ruleLenient,
			want:      [2][]segment.State{{segment.NotMember, segment.Member}, {segment.NotMember, segment.Member}},
			wantCalls: [3]int32{1, 1, 1},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newRuleStore(map[string][]string{"neighbour": {memberAlice}})
			builder := viewBuilderWith(t, &segmentruntime.Env{Binder: &ruleBinder{store: store}})
			view := buildAndCommit(t, builder, viewContent(t, doc(tt.first))).Runtime.FlagSets["a"].Segments.View

			names := []string{missLenient, "neighbour"}

			assert.Equal(t, tt.want[0], lookupAll(t, view, names...))
			assert.Equal(t, tt.wantCalls[0], store.calls.Load(), "cold evaluation")

			assert.Equal(t, tt.want[0], lookupAll(t, view, names...))
			assert.Equal(t, tt.wantCalls[1], store.calls.Load(), "second evaluation")

			reloaded := buildAndCommit(t, builder, revisionContent(t, 2, doc(tt.second)))
			view = reloaded.Runtime.FlagSets["a"].Segments.View

			assert.Equal(t, tt.want[1], lookupAll(t, view, names...))
			assert.Equal(t, tt.wantCalls[2], store.calls.Load(), "after the reload")
		})
	}
}

// flipRig is a view of two lookup segments on one connection, the store holding neither: the segment "lenient" starts
// with the rule notMember and a reload flips it, the neighbour "strict" says unknown all along.
type flipRig struct {
	builder *flagruntime.Builder
	binder  *ruleBinder
	current atomic.Pointer[segmentruntime.View]
	// began and done count the reloads that started and that finished (Build, Commit and the new view published).
	began, done atomic.Int64
	// total is the evaluations started; violations the answers that were wrong or failed; moved the answers of the
	// neighbour that were not Unknown.
	total, violations, moved atomic.Int64
}

// flipRule is the rule of a generation: 0 is lenient, 1 strict, 2 lenient, and so on.
func flipRule(gen int64) (string, segment.State) {
	if gen%2 == 0 {
		return ruleLenient, segment.NotMember
	}

	return ruleStrict, segment.Unknown
}

func flipDoc(gen int64) string {
	rule, _ := flipRule(gen)

	return missDoc(missSeg(missLenient, rule), missSeg(missStrict, ruleStrict))
}

func newFlipRig(t *testing.T) *flipRig {
	t.Helper()

	binder := &ruleBinder{store: newRuleStore(map[string][]string{})}
	rig := &flipRig{binder: binder, builder: viewBuilderWith(t, &segmentruntime.Env{Binder: binder})}

	rig.current.Store(buildAndCommit(t, rig.builder, viewContent(t, flipDoc(0))).Runtime.FlagSets["a"].Segments.View)

	return rig
}

// evaluate is one evaluation. It reads the count of finished reloads before it takes the view, so the rule of that
// generation is the oldest it may answer by; with no reload begun when it ended, it is the only one.
func (r *flipRig) evaluate(ctx context.Context) {
	first := r.done.Load()
	view := r.current.Load()
	lookups := []segment.Lookup{{Segment: missLenient, ID: memberAlice}, {Segment: missStrict, ID: memberAlice}}
	err := view.Contains(ctx, lookups)
	last := r.began.Load()
	_, want := flipRule(first)

	if err != nil || (last == first && lookups[0].State != want) {
		r.violations.Add(1)
	}

	if lookups[1].State != segment.Unknown {
		r.moved.Add(1)
	}
}

// reload flips the rule to the one of generation gen, once total evaluations have been started.
func (r *flipRig) reload(t *testing.T, gen, total int64) {
	t.Helper()

	for r.total.Load() < total {
		runtime.Gosched()
	}

	r.began.Add(1)

	built := buildAndCommit(t, r.builder, revisionContent(t, uint64(gen)+1, flipDoc(gen)))
	r.current.Store(built.Runtime.FlagSets["a"].Segments.View)
	r.done.Add(1)
}

// Evaluations that run while the missingKey of one segment is flipped, over and over, never answer by a rule older
// than the one in force when they started, the neighbour keeps its answer, and the shared client is never closed. The
// whole run is in a bubble, so a goroutine that outlives it fails the test.
func TestReloadOfMissingKeyUnderLoad(t *testing.T) {
	t.Parallel()

	const (
		workers     = 8
		evaluations = 20000
		reloads     = 50
		perReload   = evaluations/reloads - 20 // the last reload is reached before the evaluations end
	)

	synctest.Test(t, func(t *testing.T) {
		rig := newFlipRig(t)

		var wg sync.WaitGroup

		for range workers {
			wg.Go(func() {
				for rig.total.Add(1) <= evaluations {
					rig.evaluate(t.Context())
				}
			})
		}

		for gen := range int64(reloads) {
			rig.reload(t, gen+1, (gen+1)*perReload)
		}

		wg.Wait()

		assert.Zero(t, rig.violations.Load(), "evaluations that answered by an older rule")
		assert.Zero(t, rig.moved.Load(), "answers of the neighbour that changed")
		assert.Equal(t, int64(reloads), rig.done.Load())
		assert.Equal(t, int32(reloads+1), rig.binder.binds.Load(), "one binding for the file and for each reload")
		assert.Zero(t, rig.binder.store.closes.Load(), "the client of the connection is not closed by a reload")
	})
}
