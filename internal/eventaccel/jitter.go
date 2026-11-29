package eventaccel

import (
	"crypto/rand"
	"encoding/binary"
)

// randomFraction is a value in [0, 1) from the random source of the operating system.
func randomFraction() float64 {
	var buf [8]byte

	_, _ = rand.Read(buf[:])

	const (
		wordBits     = 64
		mantissaBits = 53
	)

	return float64(binary.BigEndian.Uint64(buf[:])>>(wordBits-mantissaBits)) / (1 << mantissaBits)
}

// clampFraction keeps a value of a jitter source in [0, 1].
func clampFraction(value float64) float64 {
	return min(max(value, 0), 1)
}
