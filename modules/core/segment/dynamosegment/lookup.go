package dynamosegment

import (
	"context"
	"log/slog"
	"slices"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentcall"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

// minIndexedIDs is the size of a set from which several lookups of the same set may read it through a map: below it a
// scan of the slice is as fast as a hash.
const minIndexedIDs = 16

// scansBeforeIndex is how many lookups of one set scan its ids before the call makes the map of the set. The map of a
// set of N ids costs about N hashes and the memory of its keys, so it is made only when the call asks the set so often
// that the scans cost more: a call that asks a set fewer times allocates no map of it.
const scansBeforeIndex = 16

// slot is one lookup that needs a read: the segment, the id, and the item that answers it.
type slot struct {
	cfg  *segmentConfig
	name string
	key  itemKey
	id   string
	idx  int
	// fast is true when the DAX client serves the lookup, set when the call is routed.
	fast bool
}

// setIndex answers the membership of an id in a set item that many lookups of one call ask about. It lives for one
// call and is not kept. The first [scansBeforeIndex] lookups of a set scan its ids; the next one makes the map of the
// set, so a call of M lookups on a set of N ids costs at most 16 N + M, and the map exists only for a set that is asked
// more than that. A small set, and a call of few lookups, never make one. The map of a set takes about 70 bytes per
// id.
type setIndex struct {
	asked map[itemKey]int
	sets  map[itemKey]map[string]struct{}
	multi bool
}

// plan decides the lookups that need no read (an id that is no member, an id that is too long, a segment that is not
// configured) and returns the others as slots, each with the key of the item that answers it: the member item of the
// id for the keys layout, the one item of the segment for the set layout.
func (p *Provider) plan(lookups []segment.Lookup, obs *Observation) []slot {
	slots := make([]slot, 0, len(lookups))

	for i := range lookups {
		cfg, ok := p.segs[lookups[i].Segment]
		if !ok || cfg.unsupportedFormat.Load() {
			continue // not configured or unsupported format: Unknown, counted at the end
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

		callerErr := segmentcall.CallerErr(ctx)
		if callerErr != nil {
			obs.Failure = ClassCanceled

			return &LookupError{
				Class:          obs.Failure,
				CallerDeadline: segmentcall.CallerDeadline(callerErr),
				Failed:         len(slots),
				Total:          len(lookups),
			}
		}

		obs.Failure = ClassTimeout
		p.record(ClassTimeout)

		return &LookupError{Class: obs.Failure, Failed: len(slots), Total: len(lookups)}
	}

	callCtx, cancel := p.boundedContext(ctx, p.lookupWait)
	defer cancel()

	res, route := p.fetchRouted(ctx, callCtx, slots, obs)
	err := p.answer(ctx, lookups, slots, &res, obs)

	p.attribute(ctx, &route)

	return err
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
	index := newSetIndex(slots)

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

				p.reportWrongType(ctx, each, true)

				continue
			}

			p.reportWrongType(ctx, each, false)
		}

		state := stateOf(each, res, index)
		lookups[each.idx].State = state

		if state == segment.Unknown {
			lookups[each.idx].Absent = true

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
		Class:          obs.Failure,
		CallerDeadline: obs.Failure == ClassCanceled && segmentcall.CallerDeadlineOf(ctx),
		Failed:         unanswered + wrong,
		Total:          len(lookups),
	}
}

// reportWrongType logs once for each segment, while it lasts, that the item of the set has an ids that is not a String
// Set: not on each evaluation. An item that reads well ends the report, so that a new fault is reported again.
func (*Provider) reportWrongType(ctx context.Context, each *slot, wrong bool) {
	if each.cfg.wrongSeen.Load() == wrong {
		return // the common call: nothing to report, nothing written
	}

	// the flag of the segment flips once for the calls that race on it: one of them logs
	if !each.cfg.wrongSeen.CompareAndSwap(!wrong, wrong) || !wrong {
		return
	}

	logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn,
		"dynamodb segment: the attribute ids of the set item is not a String Set; its lookups are unknown",
		slog.String("segment", each.name), slog.String("client", clientName(each.fast)))
}

// stateOf is the answer for a lookup whose item was read (or found absent). A member item of the keys layout is
// there or not. The item of a set that is absent is a segment that does not exist (an empty set has no item): a
// non-member or Unknown by the missing key setting, as for a set that does not exist in Valkey.
func stateOf(each *slot, res *fetched, index *setIndex) segment.State {
	held, found := res.items[each.key]

	switch {
	case each.cfg.layout == LayoutKeys && found:
		return segment.Member
	case each.cfg.layout == LayoutKeys:
		return segment.NotMember
	case found && index.contains(each.key, held.ids, each.id):
		return segment.Member
	case found, each.cfg.missing != MissingUnknown:
		return segment.NotMember
	}

	return segment.Unknown
}

// clientName names the client that served an item, for the log: a fixed pair of values.
func clientName(fast bool) string {
	if fast {
		return "dax"
	}

	return "table"
}

// newSetIndex is the index of a call of these slots. A call with fewer lookups than [scansBeforeIndex] has no index to
// make.
func newSetIndex(slots []slot) *setIndex {
	return &setIndex{multi: len(slots) > scansBeforeIndex}
}

// contains tells whether id is one of ids, the ids of the set item at key.
func (x *setIndex) contains(key itemKey, ids []string, id string) bool {
	if !x.multi || len(ids) < minIndexedIDs {
		return slices.Contains(ids, id)
	}

	set, ok := x.sets[key]
	if !ok {
		if x.asked == nil {
			x.asked = map[itemKey]int{}
		}

		x.asked[key]++

		if x.asked[key] <= scansBeforeIndex {
			return slices.Contains(ids, id)
		}

		if x.sets == nil {
			x.sets = map[itemKey]map[string]struct{}{}
		}

		set = make(map[string]struct{}, len(ids))
		for _, member := range ids {
			set[member] = struct{}{}
		}

		x.sets[key] = set
	}

	_, member := set[id]

	return member
}
