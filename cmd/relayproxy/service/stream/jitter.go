package stream

import (
	"crypto/rand"
	"encoding/binary"
	"time"
)

// randomFraction is the default source of the reconnect delays: a value in [0, 1) from the random source of the
// operating system (it never fails: the runtime stops the program when the source does).
func randomFraction() float64 {
	var buf [8]byte

	_, _ = rand.Read(buf[:])

	const (
		wordBits     = 64
		mantissaBits = 53
	)

	return float64(binary.BigEndian.Uint64(buf[:])>>(wordBits-mantissaBits)) / (1 << mantissaBits)
}

// reconnectDelay is the delay of the window that the source gives, to the millisecond. The clamp keeps a source that
// is not in [0, 1) inside the window.
func reconnectDelay(minDelay, maxDelay time.Duration, source func() float64) time.Duration {
	if maxDelay <= 0 {
		return 0
	}

	fraction := min(max(source(), 0), 1)

	return (minDelay + time.Duration(fraction*float64(maxDelay-minDelay))).Truncate(time.Millisecond)
}
