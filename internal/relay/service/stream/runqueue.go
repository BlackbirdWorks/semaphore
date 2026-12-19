package stream

// fifoMinSize is the size of the ring of a queue at its first push.
const fifoMinSize = 8

// fifo is a first-in first-out queue over a ring: the slots that pop frees are used by the pushes that follow, so a
// queue that is served as fast as it is filled stays small, and no entry is copied for each pop. The ring doubles when
// it is full.
type fifo[T any] struct {
	ring []T
	head int
	size int
}

func (f *fifo[T]) len() int { return f.size }

func (f *fifo[T]) push(item T) {
	if f.size == len(f.ring) {
		f.grow()
	}

	f.ring[(f.head+f.size)&(len(f.ring)-1)] = item
	f.size++
}

// grow doubles the ring and puts the entries in order at its front. The length of the ring stays a power of two, so the
// index wraps with a mask.
func (f *fifo[T]) grow() {
	next := make([]T, max(fifoMinSize, 2*len(f.ring)))

	copied := copy(next, f.ring[f.head:])
	copy(next[copied:], f.ring[:f.head])

	f.ring = next
	f.head = 0
}

// front is the oldest entry; the queue must not be empty.
func (f *fifo[T]) front() *T { return &f.ring[f.head] }

// drop removes the oldest entry; the queue must not be empty.
func (f *fifo[T]) drop() {
	var zero T

	f.ring[f.head] = zero
	f.head = (f.head + 1) & (len(f.ring) - 1)
	f.size--

	if f.size == 0 {
		f.head = 0
	}
}

// flagsetRun is the run queue of one flag set: the clients of the flag set that wait for a writer, and the number of
// writers that serve the flag set now. A flag set holds at most the cap of the service: the clients of one flag set
// that do not read cannot hold every writer of the pool.
type flagsetRun struct {
	queue    fifo[*wsClient]
	inflight int
	// listed is set while the flag set is in the rotation: it has clients waiting and is under its cap.
	listed bool
}
