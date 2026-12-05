package bootstrap

import "time"

// segments checks the segments section.
func (v *validator) segments() {
	if v.cfg.Segments != nil {
		v.tagged("segments", v.cfg.Segments)
	}
}

// lookupTimeoutOf is the lookup timeout of a connection with the default applied.
func lookupTimeoutOf(d *Duration) time.Duration {
	if d == nil {
		return DefaultLookupTimeout
	}

	return time.Duration(*d)
}
