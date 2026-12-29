package bootstrap

import (
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
)

// segments checks the segments section. The settings of segments.lru are the type of the segments files: its own rules
// ([flagspec.LRUSettings.Problems]) are the ones that a segment is held to, so they are not tags of this package.
func (v *validator) segments() {
	if v.cfg.Segments == nil {
		return
	}

	v.tagged("segments", v.cfg.Segments)

	for _, problem := range v.cfg.Segments.LRU.Problems() {
		sentinel := ErrInvalidValue
		if problem.Key == flagspec.LRUKeyTTL || problem.Key == flagspec.LRUKeyNegativeTTL {
			sentinel = ErrInvalidDuration
		}

		v.failf("segments.lru."+problem.Key, sentinel, "%s", problem.Reason)
	}

	for _, problem := range v.cfg.Segments.Resolver.Default.Breaker.Problems() {
		sentinel := ErrInvalidValue
		if problem.Key == flagspec.BreakerKeyCooldown {
			sentinel = ErrInvalidDuration
		}

		v.failf("segments.resolver.default.breaker."+problem.Key, sentinel, "%s", problem.Reason)
	}
}

// lookupTimeoutOf is the lookup timeout of a connection with the default applied.
func lookupTimeoutOf(d *Duration) time.Duration {
	if d == nil {
		return DefaultLookupTimeout
	}

	return time.Duration(*d)
}
