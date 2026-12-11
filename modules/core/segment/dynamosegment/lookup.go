package dynamosegment

import (
	"cmp"
	"context"
	"log/slog"
	"slices"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// slot is one lookup that needs a read: the segment, the id, and the item that answers it.
type slot struct {
	cfg  *segmentConfig
	name string
	key  itemKey
	id   string
	idx  int
}

// plan decides the lookups that need no read (an id that is no member, an id that is too long, a segment that is not
// configured) and returns the others as slots, each with the key of the item that answers it: the member item of the
// id for the keys layout, the one item of the segment for the set layout.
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
			slots = append(slots, slot{cfg: cfg, name: lookups[i].Segment,
				key: keyOfLookup(cfg, lookups[i].Segment, lookups[i].ID), id: lookups[i].ID, idx: i})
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

// keyOfLookup is the key of the item that answers a lookup: the id has passed [dynamoproto.CheckID].
func keyOfLookup(cfg *segmentConfig, name, id string) itemKey {
	if cfg.layout == LayoutSet {
		return itemKey{pk: dynamoproto.MetaPK(name), sk: dynamoproto.SKSet}
	}

	return itemKey{pk: dynamoproto.MetaPK(name) + "#" + id, sk: dynamoproto.SKMember}
}

// lookup runs the call: one BatchGetItem for the distinct keys of all the lookups (more only above 100 distinct keys).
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

	callCtx, cancel := p.boundedContext(ctx, p.lookupWait)
	defer cancel()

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

	// a segment whose followed version changed lately reads consistently: when one call mixes segments in and out of
	// their window, the whole call is consistent (BatchGetItem sets the read for the table, not for a key)
	consistent := p.consistent || p.inWindow(namesOf(slots))

	res := p.fetchKeys(callCtx, p.classifierFor(ctx, callCtx), keys, consistent)
	obs.RoundTrips = res.trips

	if consistent && !p.consistent {
		obs.ConsistentWindow = res.trips
	}

	return p.answer(ctx, lookups, slots, &res, obs)
}

// namesOf is the distinct segment names of the slots.
func namesOf(slots []slot) []string {
	names := make([]string, 0, len(slots))

	for i := range slots {
		if !slices.Contains(names, slots[i].name) {
			names = append(names, slots[i].name)
		}
	}

	return names
}

// answer sets the state of each slot from what was read. The failure policy is not applied here: what could not be
// answered stays Unknown. A set item whose ids is not a String Set answers nothing and fails as the store refusing the
// request, as a key of another type does on Valkey.
func (p *Provider) answer(
	ctx context.Context, lookups []segment.Lookup, slots []slot, res *fetched, obs *Observation,
) error {
	unanswered, wrong := 0, 0

	for i := range slots {
		each := &slots[i]

		if _, lost := res.failed[each.key]; lost {
			unanswered++

			continue
		}

		if each.cfg.layout == LayoutSet {
			held, found := res.items[each.key]
			if found && held.idsBad {
				wrong++

				p.reportWrongType(ctx, each.name, true)

				continue
			}

			p.reportWrongType(ctx, each.name, false)
		}

		state := p.stateOf(each, res)
		lookups[each.idx].State = state

		if state == segment.Unknown {
			continue
		}

		obs.Answered++
	}

	obs.Unknown = len(lookups) - obs.Answered

	if unanswered+wrong == 0 {
		return nil
	}

	switch {
	case unanswered == 0:
		obs.Failure = ClassServer
	case wrong == 0:
		obs.Failure = failureClass(res.class)
	default:
		obs.Failure = min(failureClass(res.class), ClassServer) // the most severe class is the lowest
	}

	return &LookupError{
		Class: obs.Failure, CallerDeadline: obs.Failure == ClassCanceled && redisproto.CallerDeadline(ctx.Err()),
		Failed: unanswered + wrong, Total: len(lookups),
	}
}

// reportWrongType logs once for each segment, while it lasts, that the item of the set has an ids that is not a String
// Set: not on each evaluation. An item that reads well ends the report, so that a new fault is reported again.
func (p *Provider) reportWrongType(ctx context.Context, name string, wrong bool) {
	p.metaMu.Lock()
	reported := p.wrongSeen[name]

	switch {
	case wrong && !reported:
		p.wrongSeen[name] = true
	case !wrong && reported:
		delete(p.wrongSeen, name)
	default:
		p.metaMu.Unlock()

		return
	}

	p.metaMu.Unlock()

	if wrong {
		logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn,
			"dynamodb segment: the attribute ids of the set item is not a String Set; its lookups are unknown",
			slog.String("segment", name))
	}
}

// stateOf is the answer for a lookup whose item was read (or found absent). A member item of the keys layout is
// there or not. The item of a set that is absent is a segment that does not exist (an empty set has no item): a
// non-member or Unknown by the missing key setting, as for a set that does not exist in Valkey.
func (p *Provider) stateOf(each *slot, res *fetched) segment.State {
	held, found := res.items[each.key]

	switch {
	case each.cfg.layout == LayoutKeys && found:
		return segment.Member
	case each.cfg.layout == LayoutKeys:
		return segment.NotMember
	case found && slices.Contains(held.ids, each.id):
		return segment.Member
	case found, p.missing != MissingUnknown:
		return segment.NotMember
	}

	return segment.Unknown
}
