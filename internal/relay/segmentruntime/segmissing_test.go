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
	mu    sync.Mutex
	calls atomic.Int32
	// closes counts Close: the runtime does not own the client of a connection, so it must never be called.
	closes atomic.Int32
}

// Close counts the call; a store that is closed while the runtime still serves it is a defect of the runtime.
func (s *ruleStore) Close() error {
	s.closes.Add(1)

	return nil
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

// Evaluations that run while the missingKey of one segment is flipped, over and over, never answer by a rule older
// than the one in force when they started, the neighbour keeps its answer, and the shared client is never closed. The
// reloader counts a reload as done only after Build and Commit returned and the new view is published; an evaluation
// reads that count before it takes the view, so the rule of that generation is the oldest one it may answer by, and
// any reload that began before it ended is a later one it may answer by too.
func TestReloadOfMissingKeyUnderLoad(t *testing.T) {
	t.Parallel()

	const (
		workers     = 8
		evaluations = 20000
		reloads     = 50
		perReload   = evaluations/reloads - 20 // evaluations that pass between two reloads: the last reload is reached
	)

	doc := func(rule string) string {
		return missDoc(missSeg(missLenient, rule), missSeg(missStrict, ruleStrict))
	}
	// the generations alternate: 0 is lenient, 1 strict, 2 lenient, ...
	rule := func(gen int64) string {
		if gen%2 == 0 {
			return ruleLenient
		}

		return ruleStrict
	}
	answerOf := func(gen int64) segment.State {
		if gen%2 == 0 {
			return segment.NotMember
		}

		return segment.Unknown
	}

	synctest.Test(t, func(t *testing.T) {
		store := newRuleStore(map[string][]string{})
		binder := &ruleBinder{store: store}
		builder := viewBuilderWith(t, &segmentruntime.Env{Binder: binder})

		var (
			current           atomic.Pointer[segmentruntime.View]
			done, began       atomic.Int64 // reloads finished and reloads started
			total, violations atomic.Int64
			neighbour         atomic.Int64 // answers of the neighbour that are not Unknown
			wg                sync.WaitGroup
		)

		current.Store(buildAndCommit(t, builder, viewContent(t, doc(rule(0)))).Runtime.FlagSets["a"].Segments.View)

		for range workers {
			wg.Go(func() {
				for total.Add(1) <= evaluations {
					first := done.Load()
					view := current.Load()
					lookups := []segment.Lookup{
						{Segment: missLenient, ID: memberAlice}, {Segment: missStrict, ID: memberAlice},
					}
					err := view.Contains(t.Context(), lookups)
					last := began.Load()

					if lookups[1].State != segment.Unknown {
						neighbour.Add(1)
					}

					// no reload began meanwhile: the rule of the generation it started with is the only one
					if last == first && lookups[0].State != answerOf(first) {
						violations.Add(1)
					}

					if err != nil {
						violations.Add(1)
					}
				}
			})
		}

		for n := int64(1); n <= reloads; n++ {
			for total.Load() < n*perReload {
				runtime.Gosched()
			}

			began.Add(1)

			built := buildAndCommit(t, builder, revisionContent(t, uint64(n)+1, doc(rule(n))))
			current.Store(built.Runtime.FlagSets["a"].Segments.View)
			done.Add(1)
		}

		wg.Wait()

		assert.Zero(t, violations.Load(), "evaluations that answered by a rule older than the one they started with")
		assert.Zero(t, neighbour.Load(), "answers of the neighbour that changed")
		assert.Equal(t, int64(reloads), done.Load())
		assert.Equal(t, int32(reloads+1), binder.binds.Load(), "one binding for the file and for each reload")
		assert.Zero(t, store.closes.Load(), "the client of the connection is not closed by a reload")
	})
}
