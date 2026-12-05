package jitter

import (
	"crypto/rand"
	"encoding/binary"
	"math"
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

// Clamp returns value in [0, 1): a NaN or a negative value is 0, and a value of 1 or more is the largest value below 1.
// A package that takes its draw from a replaceable source passes it through Clamp, so that a bad draw cannot push a
// delay out of its range.
func Clamp(value float64) float64 {
	switch {
	case math.IsNaN(value) || value < 0:
		return 0
	case value >= 1:
		return math.Nextafter(1, 0)
	}

	return value
}
