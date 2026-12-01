// Package jitter is the default random source of the delays that spread out retries: a fraction in [0, 1) from the
// random source of the operating system. A package that spreads a delay keeps a field of type func() float64 so that a
// test can replace it, and defaults it to [Fraction].
package jitter
