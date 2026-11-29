package fleet

// The constants of splitmix64.
const (
	gamma   = 0x9e3779b97f4a7c15
	mixA    = 0xbf58476d1ce4e5b9
	mixB    = 0x94d049bb133111eb
	shiftA  = 30
	shiftB  = 27
	shiftC  = 31
	topBits = 33
)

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
	r.state += gamma
	z := r.state
	z = (z ^ (z >> shiftA)) * mixA
	z = (z ^ (z >> shiftB)) * mixB

	return z ^ (z >> shiftC)
}

// intn returns a number in [0, n), n > 0 and small: the top 31 bits are used, so the conversion never overflows.
func (r *rng) intn(n int) int { return int(r.next()>>topBits) % n }
