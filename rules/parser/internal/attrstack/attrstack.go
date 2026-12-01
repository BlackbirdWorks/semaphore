package attrstack

// Stack is the visitor's attribute stack. The first Inline
// entries live in the struct itself so that, with evalState on the
// goroutine stack, nested paths do not allocate; deeper entries spill to
// more. Nothing takes the address of inline, which would move the whole
// evalState to the heap.
type Stack struct {
	inline [Inline]any
	more   []any
	n      int
}

// Inline is the number of entries that live in the struct itself.
//
// A path of n segments pushes n-1 entries, so a path of up to Inline+1 segments makes no allocation. A longer one
// spills: [Stack.Reserve] makes room for the spill in one allocation.
const Inline = 8

// Push adds v on top of the stack.
func (s *Stack) Push(v any) {
	if s.n < Inline {
		s.inline[s.n] = v
	} else {
		s.more = append(s.more, v)
	}

	s.n++
}

// Reserve makes room for n entries beyond the inline ones, so that the pushes that spill allocate once.
func (s *Stack) Reserve(n int) {
	if cap(s.more) < n {
		s.more = make([]any, 0, n)
	}
}

// Top returns the last pushed entry; s must not be empty.
func (s *Stack) Top() any {
	if s.n <= Inline {
		return s.inline[s.n-1]
	}

	return s.more[s.n-1-Inline]
}

// Pop drops the last pushed entry; s must not be empty.
func (s *Stack) Pop() {
	s.n--
	if s.n >= Inline {
		s.more = s.more[:s.n-Inline]
	}
}

// Clear empties the stack.
func (s *Stack) Clear() {
	s.n = 0
	s.more = s.more[:0]
}

// Len is the number of entries on the stack.
func (s *Stack) Len() int { return s.n }
