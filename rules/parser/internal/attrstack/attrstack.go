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
	hint   int
}

// Inline is the number of entries that live in the struct itself.
//
// A path of n segments pushes n-1 entries, so a path of up to Inline+1 segments makes no allocation. A longer one
// spills: [Stack.Reserve] makes room for the spill in one allocation.
const Inline = 8

// Push adds value on top of the stack.
func (s *Stack) Push(value any) {
	if s.n < Inline {
		s.inline[s.n] = value
	} else {
		if cap(s.more) < s.hint {
			s.more = make([]any, 0, s.hint)
		}

		s.more = append(s.more, value)
	}

	s.n++
}

// Reserve says that n entries beyond the inline ones may come, so that the first push that spills allocates room for
// all of them at once. It allocates nothing itself: a path that stops before it spills costs nothing.
func (s *Stack) Reserve(n int) {
	s.hint = n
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
