package jitter

import (
	"crypto/rand"
	"encoding/binary"
)

const (
	wordBits     = 64
	mantissaBits = 53
)

// Fraction returns a value in [0, 1) from the random source of the operating system. It never fails: the runtime
// stops the program when the source does.
func Fraction() float64 {
	var buf [8]byte

	_, _ = rand.Read(buf[:])

	return float64(binary.BigEndian.Uint64(buf[:])>>(wordBits-mantissaBits)) / (1 << mantissaBits)
}
