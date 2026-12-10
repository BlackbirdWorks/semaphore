package dynamosegment

import (
	"cmp"
	"context"
	"slices"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
)

// slot is one lookup that needs a read: the segment, the id, and the item that answers it.
type slot struct {
	cfg  *segmentConfig
	name string
	id   string
	key  itemKey
	idx  int
}

// plan decides the lookups that need no read (an id that is no member, an id that is too long, a segment that is not
// configured) and returns the others as slots.
func (p *Provider) plan(lookups []segment.Lookup, obs *Observation) []slot {
	slots := make([]slot, 0, len(lookups))

	for i := range lookups {
		cfg, ok := p.segs[lookups[i].Segment]
		if !ok {
			continue // not configured: Unknown, counted at the end
		}

		err := dynamoproto.CheckID(lookups[i].ID)

		switch {
		case err == nil && len(lookups[i].ID) <= p.maxID:
			slots = append(slots, slot{cfg: cfg, name: lookups[i].Segment, id: lookups[i].ID, idx: i})
		case len(lookups[i].ID) > p.maxID:
			obs.Oversized++
		default:
			// an empty id and a text that is no UTF-8 cannot be stored as a member: no request, not a member
			lookups[i].State = segment.NotMember
			obs.Answered++
		}
	}

	return slots
}

// keyOfSlot is the key of the item that answers the lookup, in the generation that the entry holds.
func keyOfSlot(each *slot, entry *metaEntry) itemKey {
	pk := dynamoproto.MemberPK(each.name, entry.meta.Gen)

	if each.cfg.layout == LayoutSet {
		return itemKey{pk: pk, sk: dynamoproto.ShardSK(dynamoproto.Shard(each.id, int(entry.meta.Shards)))}
	}

	return itemKey{pk: pk, sk: dynamoproto.SKMemberPrefix + each.id}
}

// namesOf returns the distinct segments of the slots, sorted.
func namesOf(slots []slot) []string {
	var names []string

	for i := range slots {
		if !slices.Contains(names, slots[i].name) {
			names = append(names, slots[i].name)
		}
	}

	slices.Sort(names)

	return names
}

// lookup runs the call. A panic of the client is recovered by the goroutine that ran it, never here: nothing a failed
// call left is kept.
func (p *Provider) lookup(ctx context.Context, lookups []segment.Lookup, obs *Observation) error {
	slots := p.plan(lookups, obs)
	if len(slots) == 0 {
		obs.Unknown = len(lookups) - obs.Answered

		return nil
	}

	ctxErr := ctx.Err()
	if ctxErr != nil {
		obs.Unknown = len(lookups) - obs.Answered
		obs.Failure = ClassCanceled

		return &LookupError{Class: obs.Failure, CallerDeadline: redisproto.CallerDeadline(ctxErr),
			Failed: len(slots), Total: len(lookups)}
	}

	callCtx, cancel := p.callContext(ctx)
	defer cancel()

	classify := p.classifierFor(ctx, callCtx)
	names := namesOf(slots)
	failed := map[string]Class{}

	// a segment whose generation was never read: one call for the metadata of those, then the lookups
	cold := p.coldNames(names)
	if len(cold) > 0 {
		res, _ := p.readMeta(callCtx, classify, cold)
		obs.RoundTrips += res.trips

		for _, name := range cold {
			if _, bad := res.failed[metaKeyOf(name)]; bad {
				failed[name] = max(res.class, ClassUnavailable)
			}
		}
	}

	res, entries := p.readSlots(callCtx, classify, slots, names, failed)
	obs.RoundTrips += res.trips

	return p.answer(lookups, slots, &res, entries, failed, obs)
}

// coldNames returns the segments among names that no read of the metadata has completed for.
func (p *Provider) coldNames(names []string) []string {
	var cold []string

	for _, name := range names {
		entry := p.entryOf(name)
		if !entry.read {
			cold = append(cold, name)
		}
	}

	return cold
}

// readSlots reads, in ONE BatchGetItem (more only above 100 distinct keys), the items of the slots and the metadata
// items of the segments whose held metadata is older than the interval. It returns what was read and the entries that
// the slots were planned with.
func (p *Provider) readSlots(
	call context.Context, classify classifier, slots []slot, names []string, failed map[string]Class,
) (fetched, map[string]metaEntry) {
	entries := make(map[string]metaEntry, len(names))
	now := clock.Mono()

	var (
		keys   []itemKey
		piggy  []string
		wanted = map[itemKey]struct{}{}
	)

	for _, name := range names {
		entry := p.entryOf(name)
		entries[name] = entry

		if entry.read && entry.stale(now, p.metaInterval) {
			piggy = append(piggy, name)
			wanted[metaKeyOf(name)] = struct{}{}
		}
	}

	for i := range slots {
		if _, bad := failed[slots[i].name]; bad {
			continue
		}

		entry := entries[slots[i].name]
		slots[i].key = keyOfSlot(&slots[i], &entry)
		wanted[slots[i].key] = struct{}{}
	}

	for key := range wanted {
		keys = append(keys, key)
	}

	if len(keys) == 0 {
		return fetched{}, entries
	}

	slices.SortFunc(keys, func(a, b itemKey) int {
		if a.pk != b.pk {
			return cmp.Compare(a.pk, b.pk)
		}

		return cmp.Compare(a.sk, b.sk)
	})

	res := p.fetchKeys(call, classify, keys, p.consistent)

	if len(piggy) > 0 {
		p.applyMeta(piggy, &res)
	}

	return res, entries
}

// answer sets the state of each slot from what was read. The failure policy is not applied here: what could not be
// answered stays Unknown.
func (p *Provider) answer(
	lookups []segment.Lookup, slots []slot, res *fetched, entries map[string]metaEntry, failed map[string]Class,
	obs *Observation,
) error {
	class := res.class
	unanswered := 0

	for i := range slots {
		each := &slots[i]

		if cls, bad := failed[each.name]; bad {
			unanswered++
			class = max(class, cls)

			continue
		}

		if _, lost := res.failed[each.key]; lost {
			unanswered++

			continue
		}

		lookups[each.idx].State = p.stateOf(each, res, entries[each.name])
		obs.Answered++
	}

	obs.Unknown = len(lookups) - obs.Answered
	if unanswered == 0 {
		return nil
	}

	obs.Failure = max(class, ClassUnavailable)

	return &LookupError{Class: obs.Failure, Failed: unanswered, Total: len(lookups)}
}

// stateOf is the answer for a lookup whose item was read (or found absent).
func (p *Provider) stateOf(each *slot, res *fetched, planned metaEntry) segment.State {
	if held, ok := res.items[each.key]; ok {
		if each.cfg.layout == LayoutKeys || slices.Contains(held.ids, each.id) {
			return segment.Member
		}
	}

	// not found: a segment with a metadata item exists, so it is not a member; a segment with none may not exist
	managed := planned.found || p.entryOf(each.name).found
	if managed || p.missing != MissingUnknown {
		return segment.NotMember
	}

	return segment.Unknown
}
