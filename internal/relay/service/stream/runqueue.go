package stream

// runqCompact is the number of served entries after which a queue is moved to the front of its array.
const runqCompact = 1024

// fifo is a first-in first-out queue over a slice: pop moves a head index, so no entry is copied for each pop. The
// slice is reused when the queue empties, and compacted now and then when it never does.
type fifo[T any] struct {
	items []T
	head  int
}

func (f *fifo[T]) len() int { return len(f.items) - f.head }

func (f *fifo[T]) push(item T) { f.items = append(f.items, item) }

// front is the oldest entry; the queue must not be empty.
func (f *fifo[T]) front() *T { return &f.items[f.head] }

// drop removes the oldest entry; the queue must not be empty.
func (f *fifo[T]) drop() {
	var zero T

	f.items[f.head] = zero
	f.head++

	switch {
	case f.head == len(f.items):
		f.items = f.items[:0]
		f.head = 0
	case f.head >= runqCompact && f.head*2 >= len(f.items):
		// under a steady load the queue is never empty: move what is left to the front now and then
		f.items = f.items[:copy(f.items, f.items[f.head:])]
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
