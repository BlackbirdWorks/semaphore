package segmentstest

import (
	"context"
	"errors"
	"fmt"
	"iter"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
)

var errUnanswered = errors.New("the store gave no answer")

var _ ReadBack = (*RelayReadBack)(nil)

// RelayReadBack is the [ReadBack] of the relay for one segment: the resolver in front of the provider answers the
// lookups, and the snapshot source of the provider lists the members.
type RelayReadBack struct {
	resolver *resolver.Resolver
	members  func(ctx context.Context, name string) iter.Seq2[string, error]
	name     string
	layout   segments.Layout
}

// NewRelayReadBack returns the relay-side reader of the segment name. members is the Members method of the provider
// (the snapshot source); it is only called for the set layout.
func NewRelayReadBack(
	res *resolver.Resolver,
	members func(ctx context.Context, name string) iter.Seq2[string, error],
	name string,
	layout segments.Layout,
) *RelayReadBack {
	return &RelayReadBack{resolver: res, members: members, name: name, layout: layout}
}

// Contains implements [ReadBack].
func (r *RelayReadBack) Contains(ctx context.Context, ids ...string) ([]bool, error) {
	lookups := make([]segment.Lookup, len(ids))
	for i, id := range ids {
		lookups[i] = segment.Lookup{Segment: r.name, ID: id}
	}

	err := r.resolver.Contains(ctx, lookups)
	if err != nil {
		return nil, fmt.Errorf("contains: %w", err)
	}

	out := make([]bool, len(ids))

	for i := range lookups {
		// a lookup that the store did not answer is not "not a member": a read-back must not take it for one
		if lookups[i].State == segment.Unknown && !lookups[i].Absent {
			return nil, fmt.Errorf("contains: the lookup of %q has no answer: %w", ids[i], errUnanswered)
		}

		out[i] = lookups[i].State == segment.Member
	}

	return out, nil
}

// Members implements [ReadBack]. The keys layout has no list.
func (r *RelayReadBack) Members(ctx context.Context) ([]string, bool, error) {
	if r.layout == segments.LayoutKeys {
		return nil, false, nil
	}

	var members []string

	for member, err := range r.members(ctx, r.name) {
		// a set with no member has no key in the store: the relay reads "missing", which holds no member
		if errors.Is(err, segment.ErrSegmentMissing) {
			return nil, true, nil
		}

		if err != nil {
			return nil, true, fmt.Errorf("members: %w", err)
		}

		members = append(members, member)
	}

	return members, true, nil
}
