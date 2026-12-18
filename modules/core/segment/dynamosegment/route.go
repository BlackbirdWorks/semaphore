package dynamosegment

import (
	"cmp"
	"context"
	"slices"
	"sync"

	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// keysOf is the distinct keys of the slots, sorted.
func keysOf(slots []slot) []itemKey {
	if len(slots) == 1 {
		return []itemKey{slots[0].key}
	}

	distinct := make(map[itemKey]struct{}, len(slots))
	for i := range slots {
		distinct[slots[i].key] = struct{}{}
	}

	keys := make([]itemKey, 0, len(distinct))
	for key := range distinct {
		keys = append(keys, key)
	}

	slices.SortFunc(keys, func(a, b itemKey) int {
		return cmp.Or(cmp.Compare(a.pk, b.pk), cmp.Compare(a.sk, b.sk))
	})

	return keys
}

// follows reports whether the version of the segment is followed, so that a change opens its window.
func (c *segmentConfig) follows() bool { return c.versionKey != "" || c.metaVersion }

// split divides the slots of a call between the two clients. Without a DAX client every lookup goes to the table, and
// the whole call is consistent when any segment is in its window (BatchGetItem sets the read for the table, not for a
// key). With one, the lookups of a segment in its window (and of a segment that follows a version that was not read
// yet: the cluster may hold items from before the first read) go to the table, consistent; the others go to DAX,
// eventually consistent.
func (p *Provider) split(slots []slot) ([]slot, []slot) {
	if p.accel == nil || p.consistent {
		return slots, nil
	}

	var plain, fast []slot

	inside := p.windowed(namesOf(slots))

	for i := range slots {
		if inside[slots[i].name] {
			plain = append(plain, slots[i])
		} else {
			slots[i].fast = true
			fast = append(fast, slots[i])
		}
	}

	return plain, fast
}

// windowed tells, for each name, whether the lookups of its segment must read the table now: its consistent window is
// open, or it follows a version of which no token was seen yet. A window that has ended is dropped.
func (p *Provider) windowed(names []string) map[string]bool {
	p.metaMu.Lock()
	defer p.metaMu.Unlock()

	now := p.now()
	out := make(map[string]bool, len(names))

	for _, name := range names {
		until, open := p.window[name]
		if open && !now.Before(until) {
			delete(p.window, name)
			p.windows.Store(int64(len(p.window)))

			open = false
		}

		_, seen := p.tokens[name]
		out[name] = open || p.segs[name].follows() && !seen
	}

	return out
}

// fetchRouted reads the keys of the slots from the client that each belongs to: one request for each client involved
// (more only above 100 keys for one client), the two sent at the same time.
func (p *Provider) fetchRouted(ctx, callCtx context.Context, slots []slot, obs *Observation) (fetched, routing) {
	classify := p.classifierFor(ctx, callCtx)

	if p.accel == nil {
		// a segment whose followed version changed lately reads consistently: when one call mixes segments in and out
		// of their window, the whole call is consistent
		consistent := p.consistent || (p.windows.Load() > 0 && p.inWindow(namesOf(slots)))
		res := p.fetchKeys(callCtx, classify, keysOf(slots), consistent)
		obs.RoundTrips = res.trips

		if consistent && !p.consistent {
			obs.ConsistentWindow = res.trips
		}

		return res, routing{}
	}

	plain, fast := p.split(slots)

	var plainRes, fastRes fetched

	switch {
	case len(plain) == 0:
		fastRes = p.fetchAccelerated(callCtx, classify, fast)
	case len(fast) == 0:
		plainRes = p.fetchPlain(callCtx, classify, plain)
	default:
		var wait sync.WaitGroup

		wait.Go(func() {
			err := panicguard.Call(callCtx, "dynamodb segment accelerated read", func() {
				fastRes = p.fetchAccelerated(callCtx, classify, fast)
			})
			if err != nil {
				fastRes = lost(keysOf(fast), ClassUnavailable)
			}
		})

		plainRes = p.fetchPlain(callCtx, classify, plain)

		wait.Wait()
	}

	obs.RoundTrips = plainRes.trips + fastRes.trips
	obs.AcceleratorBypassed = len(plain)

	if !p.consistent {
		obs.ConsistentWindow = plainRes.trips
	}

	p.accelStats.bypass(len(plain))

	// the outcome of each client is recorded by [Provider.attribute] once the items are decoded
	route := routing{plain: plainRes, fast: fastRes, sentPlain: len(plain) > 0, sentFast: len(fast) > 0}

	if plainRes.items == nil {
		return fastRes, route
	}

	if fastRes.items == nil {
		return plainRes, route // nothing came through DAX: nothing to merge
	}

	merged := fetched{items: map[itemKey]item{}, failed: map[itemKey]struct{}{}}
	merged.merge(&plainRes)
	merged.merge(&fastRes)

	return merged, route
}

// routing keeps what each client of one call returned, so that the health of each is recorded after the call: only
// what the client itself did counts (transport and service errors), never the data of an item it answered.
type routing struct {
	plain, fast         fetched
	sentPlain, sentFast bool
}

// attribute records the outcome of the call for each client that it used: a failure of the cluster says nothing of
// the table, and the other way round. An item that cannot be decoded is a fault of the data of its segment, not of the
// client that answered: it is logged for the segment (with the client it came through) and answered as Unknown, and
// it never changes the state of a client. Without a DAX client the call records its own outcome and nothing is done
// here.
func (p *Provider) attribute(ctx context.Context, route *routing) {
	if p.accel == nil {
		return
	}

	if route.sentFast {
		p.accelStats.record(ctx, p.now(), route.fast.trips, route.fast.class, route.fast.cause)
	}

	if route.sentPlain {
		p.record(route.plain.class)
	}
}

// fetchPlain reads from the table, consistently: the segments here are in their window.
func (p *Provider) fetchPlain(call context.Context, classify classifier, slots []slot) fetched {
	return p.fetchFrom(call, p.client, classify, keysOf(slots), true)
}

// fetchAccelerated reads through the DAX client, eventually consistent (DAX serves nothing else from its cache).
func (p *Provider) fetchAccelerated(call context.Context, classify classifier, slots []slot) fetched {
	return p.fetchFrom(call, p.accel, classify, keysOf(slots), false)
}
