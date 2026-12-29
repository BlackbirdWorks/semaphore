package segmentruntime

import (
	"cmp"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
)

// LookupCache is one lookup segment of a binding: its connection, its name, the number of cached answers and the
// settings of its breaker. It holds no key and no id.
type LookupCache struct {
	// Connection is the name in the bootstrap file.
	Connection string `json:"connection"`
	// Name is the name of the segment.
	Name string `json:"name"`
	// Entries is the number of cached answers.
	Entries int `json:"entries"`
	// BreakerFailures and BreakerCooldown are zero for a segment without a breaker.
	BreakerFailures int           `json:"breakerFailures,omitempty"`
	BreakerCooldown time.Duration `json:"breakerCooldown,omitempty"`
}

// lookupID tells one definition of a lookup segment from another: its connection, its name and its identity.
type lookupID struct {
	connection, name, identity string
}

// listedResolver is one resolver that was asked about one segment.
type listedResolver struct {
	res  *resolver.Resolver
	name string
}

// lookupCaches lists the lookup segments of the bindings, sorted by connection and name, each definition once: the
// bindings of two generations (a flag set that keeps its flags beside one that follows the file) may share a resolver,
// or have resolvers of their own for the same definition, whose cached answers are then added up.
func lookupCaches(bindings []*segBinding) []LookupCache {
	var out []LookupCache

	listed := map[lookupID]int{}
	counted := map[listedResolver]struct{}{}

	for _, b := range bindings {
		if b.res == nil || len(b.lookups) == 0 {
			continue
		}

		status := b.res.Status()

		for _, name := range b.lookups {
			seg, ok := status.Segments[name]
			if _, seen := counted[listedResolver{res: b.res, name: name}]; seen || !ok {
				continue
			}

			counted[listedResolver{res: b.res, name: name}] = struct{}{}

			id := lookupID{connection: b.connection, name: name, identity: b.ids[name]}
			if at, known := listed[id]; known {
				out[at].Entries += seg.Entries

				continue
			}

			listed[id] = len(out)
			out = append(out, LookupCache{
				Connection: b.connection, Name: name, Entries: seg.Entries,
				BreakerFailures: seg.BreakerFailures, BreakerCooldown: seg.BreakerCooldown,
			})
		}
	}

	slices.SortFunc(out, func(a, b LookupCache) int {
		return cmp.Or(cmp.Compare(a.Connection, b.Connection), cmp.Compare(a.Name, b.Name))
	})

	return out
}
