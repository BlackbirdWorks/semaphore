package resolver

import (
	"context"
	"sync/atomic"
)

type tallyKey struct{}

// Tally adds up what the calls of [Resolver.Contains] and [Inflight.Wait] did for one request: it is what a trace span
// of an evaluation tells about the store. It holds counts only. The calls of several connections of one evaluation
// add to it at the same time, so the counts are atomic. A context carries it only when the relay exports traces
// ([WithTally]): a call whose context has none adds nothing and allocates nothing.
type Tally struct {
	lookups    atomic.Int64
	hits       atomic.Int64
	misses     atomic.Int64
	coalesced  atomic.Int64
	storeCalls atomic.Int64
}

// TallyCounts are the counts of a [Tally].
type TallyCounts struct {
	// Lookups is the number of lookups that the calls were asked.
	Lookups int
	// Hits is the number of them answered by the cache (the LRU).
	Hits int
	// Misses is the number of them that the calls asked the store for.
	Misses int
	// Coalesced is the number of them that joined a call that existed already.
	Coalesced int
	// StoreCalls is the number of calls to the store that the evaluation started (resolver batches, one for each
	// attempt, a refused one included), not the round trips on the wire: zero when no call of the evaluation reached
	// for the store, which a cache hit and a joined call both give.
	StoreCalls int
}

// WithTally returns a context whose calls to the resolver add to the tally.
func WithTally(ctx context.Context, tally *Tally) context.Context {
	return context.WithValue(ctx, tallyKey{}, tally)
}

// TallyFromContext returns the tally that [WithTally] put in ctx, nil when there is none.
func TallyFromContext(ctx context.Context) *Tally { return tallyOf(ctx) }

func tallyOf(ctx context.Context) *Tally {
	//nolint:errcheck // nil check handles context without tally
	tally, _ := ctx.Value(tallyKey{}).(*Tally)

	return tally
}

// Counts returns the counts so far.
func (t *Tally) Counts() TallyCounts {
	return TallyCounts{
		Lookups: int(t.lookups.Load()), Hits: int(t.hits.Load()), Misses: int(t.misses.Load()),
		Coalesced: int(t.coalesced.Load()), StoreCalls: int(t.storeCalls.Load()),
	}
}

func (t *Tally) add(obs *CallObservation) {
	t.lookups.Add(int64(obs.Lookups))
	t.hits.Add(int64(obs.Hits))
	t.misses.Add(int64(obs.Misses))
	t.coalesced.Add(int64(obs.Coalesced))
	t.storeCalls.Add(int64(obs.StoreCalls))
}
