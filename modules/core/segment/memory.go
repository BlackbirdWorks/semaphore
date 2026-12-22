package segment

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"maps"
)

// AbsentVersion is the version token that a store gives a segment it does not hold: no stored value can be equal to
// it.
const AbsentVersion = "absent"

const (
	maxMemberLen     = 4096
	lineEndLen       = 2 // CRLF
	initialMemberBuf = 512

	// DefaultMaxMembers is the default Limits.MaxMembers.
	DefaultMaxMembers = 10_000_000
	// DefaultMaxBytes is the default Limits.MaxBytes.
	DefaultMaxBytes = 512 << 20
)

var (
	// ErrMemberTooLong is returned by ReadMemberSet for a line that is too long to be an identifier.
	ErrMemberTooLong = errors.New("a member line is longer than 4096 bytes")
	// ErrTooManyMembers is returned by ReadMemberSet when the file has more rows than Limits.MaxMembers.
	ErrTooManyMembers = errors.New("the member file has too many rows")
	// ErrMembersTooLarge is returned by ReadMemberSet when the file is larger than Limits.MaxBytes.
	ErrMembersTooLarge = errors.New("the member file is too large")
)

// MemberSet is the members of one segment, as a hash set. It is immutable once built.
type MemberSet struct {
	set map[string]struct{}
}

// MemberSetBuilder builds a MemberSet one member at a time, straight into the set: no list of the members exists.
// The zero value is ready to use.
type MemberSetBuilder struct {
	set map[string]struct{}
}

// MemoryProvider is a Provider of segments whose members are held in memory, as a hash set per segment. It serves
// the segments of type file and the tests. It is immutable and safe for concurrent use: a change of the members is
// a new MemoryProvider. A lookup of a segment it does not hold is NotMember, or Unknown with
// WithMissing(MissingUnknown).
type MemoryProvider struct {
	NoCapabilities

	sets    map[string]*MemberSet
	missing MissingKey
}

// Limits bounds what ReadMemberSet reads. A zero field means its default.
type Limits struct {
	// MaxMembers is the most non-empty rows of the file (duplicates count).
	MaxMembers int
	// MaxBytes is the most bytes of the file, line ends included.
	MaxBytes int64
}

// countingReader counts the bytes that it reads and fails with ErrMembersTooLarge once they are more than limit: the
// limit is the size of the file, whatever its line ends.
type countingReader struct {
	reader io.Reader
	read   int64
	limit  int64
}

// NewMemberSet returns the set of the given members (duplicates are one member). The slice is not retained.
func NewMemberSet(members []string) *MemberSet {
	set := make(map[string]struct{}, len(members))
	for _, member := range members {
		set[member] = struct{}{}
	}

	return &MemberSet{set: set}
}

// Len is the number of distinct members.
func (s *MemberSet) Len() int {
	if s == nil {
		return 0
	}

	return len(s.set)
}

// Contains reports whether id is a member.
func (s *MemberSet) Contains(id string) bool {
	_, ok := s.set[id]

	return ok
}

// Equal reports whether the two sets hold the same members. A nil set is the empty set.
func (s *MemberSet) Equal(other *MemberSet) bool {
	if s == other {
		return true
	}

	if s.Len() != other.Len() {
		return false
	}

	if s == nil || other == nil {
		return true
	}

	for id := range s.set {
		if _, ok := other.set[id]; !ok {
			return false
		}
	}

	return true
}

// All yields the members, in no particular order.
func (s *MemberSet) All() iter.Seq[string] {
	return func(yield func(string) bool) {
		for id := range s.set {
			if !yield(id) {
				return
			}
		}
	}
}

// NewMemberSetBuilder returns a builder with room for size members, for a caller that knows the count (a negative size
// is no room).
func NewMemberSetBuilder(size int) MemberSetBuilder {
	if size <= 0 {
		return MemberSetBuilder{}
	}

	return MemberSetBuilder{set: make(map[string]struct{}, size)}
}

// Add adds a member and reports whether it was new.
func (b *MemberSetBuilder) Add(id string) bool {
	if b.set == nil {
		b.set = make(map[string]struct{})
	}

	before := len(b.set)
	b.set[id] = struct{}{}

	return len(b.set) > before
}

// Len is the number of distinct members added.
func (b *MemberSetBuilder) Len() int { return len(b.set) }

// Build returns the set and resets the builder: the set takes the map, nothing is copied.
func (b *MemberSetBuilder) Build() *MemberSet {
	set := b.set
	if set == nil {
		set = map[string]struct{}{}
	}

	b.set = nil

	return &MemberSet{set: set}
}

// NewMemoryProvider returns a provider of the given members, indexed by segment name. The slices are copied.
func NewMemoryProvider(members map[string][]string) *MemoryProvider {
	sets := make(map[string]*MemberSet, len(members))
	for name, ids := range members {
		sets[name] = NewMemberSet(ids)
	}

	return &MemoryProvider{sets: sets}
}

// NewMemoryProviderFromSets returns a provider of the given sets, indexed by segment name. The sets are shared, not
// copied: they are immutable.
func NewMemoryProviderFromSets(sets map[string]*MemberSet) *MemoryProvider {
	return &MemoryProvider{sets: maps.Clone(sets)}
}

// WithMissing returns a provider that answers a lookup of a segment it does not hold as the policy says: the default
// (empty) is MissingNotMember, MissingUnknown leaves the state Unknown.
func (p *MemoryProvider) WithMissing(missing MissingKey) *MemoryProvider {
	return &MemoryProvider{sets: p.sets, missing: missing}
}

// Contains implements Provider. It does not allocate.
func (p *MemoryProvider) Contains(ctx context.Context, lookups []Lookup) error {
	err := ctx.Err()
	if err != nil {
		return fmt.Errorf("segment lookup: %w", err)
	}

	for i := range lookups {
		set, ok := p.sets[lookups[i].Segment]
		if !ok {
			if p.missing.Effective() == MissingNotMember {
				lookups[i].State = NotMember
			} else {
				lookups[i].Absent = true
			}

			continue
		}

		if set.Contains(lookups[i].ID) {
			lookups[i].State = Member
		} else {
			lookups[i].State = NotMember
		}
	}

	return nil
}

// ReadMemberSet reads the members of a segment of type file, one value per line, straight into the set (no list of
// the members is built). A UTF-8 byte order mark at the start is ignored; leading and trailing blanks (including a
// carriage return) are removed, empty lines are ignored, duplicates are one member, and nothing else is interpreted.
func ReadMemberSet(r io.Reader, limits Limits) (*MemberSet, error) {
	if limits.MaxMembers <= 0 {
		limits.MaxMembers = DefaultMaxMembers
	}

	if limits.MaxBytes <= 0 {
		limits.MaxBytes = DefaultMaxBytes
	}

	counted := &countingReader{reader: r, limit: limits.MaxBytes}

	scanner := bufio.NewScanner(counted)
	// the buffer holds a member of the longest length and its line end (LF or CRLF)
	scanner.Buffer(make([]byte, 0, initialMemberBuf), maxMemberLen+lineEndLen)

	set := &MemberSet{set: map[string]struct{}{}}
	rows := 0

	first := true

	for scanner.Scan() {
		line := scanner.Bytes()

		if first {
			line = bytes.TrimPrefix(line, []byte("\xEF\xBB\xBF")) // the UTF-8 byte order mark
			first = false
		}

		trimmed := bytes.TrimSpace(line) // before the conversion: a blank line costs no string
		if len(trimmed) == 0 {
			continue
		}

		member := string(trimmed)

		if len(member) > maxMemberLen {
			return nil, ErrMemberTooLong
		}

		rows++
		if rows > limits.MaxMembers {
			return nil, fmt.Errorf("%w: more than %d", ErrTooManyMembers, limits.MaxMembers)
		}

		set.set[member] = struct{}{}
	}

	err := scanner.Err()
	if errors.Is(err, ErrMembersTooLarge) {
		return nil, fmt.Errorf("%w: more than %d bytes", ErrMembersTooLarge, limits.MaxBytes)
	}

	if errors.Is(err, bufio.ErrTooLong) {
		return nil, ErrMemberTooLong
	}

	if err != nil {
		return nil, fmt.Errorf("reading the members: %w", err)
	}

	return set, nil
}

func (c *countingReader) Read(buf []byte) (int, error) {
	got, err := c.reader.Read(buf)

	c.read += int64(got)
	if c.read > c.limit {
		return got, ErrMembersTooLarge
	}

	if errors.Is(err, io.EOF) {
		return got, io.EOF // a reader ends with the bare io.EOF
	}

	if err != nil {
		return got, fmt.Errorf("read members: %w", err)
	}

	return got, nil
}
