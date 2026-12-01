package stream

import (
	"time"
)

// reconnectDelay is the delay of the window that the source gives, to the millisecond. The clamp keeps a source that
// is not in [0, 1) inside the window.
func reconnectDelay(minDelay, maxDelay time.Duration, source func() float64) time.Duration {
	if maxDelay <= 0 {
		return 0
	}

	fraction := min(max(source(), 0), 1)

	return (minDelay + time.Duration(fraction*float64(maxDelay-minDelay))).Truncate(time.Millisecond)
}
