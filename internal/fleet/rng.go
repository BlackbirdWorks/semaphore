package fleet

// rng is a splitmix64 generator: small, seeded, with no shared state, so the same seed gives the same sequence.
type rng struct{ state uint64 }

// newRNG seeds a stream: the same seed and stream name give the same sequence.
func newRNG(seed uint64, stream string) *rng {
	r := &rng{state: seed}

	for i := range len(stream) {
		r.state ^= uint64(stream[i])
		r.next()
	}

	r.next()

	return r
}

func (r *rng) next() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb

	return z ^ (z >> 31)
}

// intn returns a number in [0, n), n > 0 and small: the top 31 bits are used, so the conversion never overflows.
func (r *rng) intn(n int) int { return int(r.next()>>33) % n }
