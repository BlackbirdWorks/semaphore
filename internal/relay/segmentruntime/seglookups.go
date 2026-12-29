package segmentruntime

import (
	"cmp"
	"slices"
	"time"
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

// lookupCaches lists the lookup segments of the bindings, sorted by connection and name.
func lookupCaches(bindings []*segBinding) []LookupCache {
	var out []LookupCache

	for _, b := range bindings {
		if b.res == nil || len(b.lookups) == 0 {
			continue
		}

		status := b.res.Status()

		for _, name := range b.lookups {
			seg, ok := status.Segments[name]
			if !ok {
				continue
			}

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
