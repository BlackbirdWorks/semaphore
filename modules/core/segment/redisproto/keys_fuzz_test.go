package redisproto_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
)

// storedKey is one key a segment writer or a reader names: the key of a set, the metadata hash, or the key of one
// member under the keys layout.
type storedKey struct {
	name   string
	member string
	kind   uint8
}

func (k storedKey) text(prefix string) string {
	switch k.kind % 3 {
	case 0:
		return redisproto.DefaultKey(prefix, k.name, redisproto.LayoutSet)
	case 1:
		return redisproto.MetaKey(prefix, k.name)
	default:
		return redisproto.DefaultKey(prefix, k.name, redisproto.LayoutKeys) + k.member
	}
}

// identity is what the key stands for: members only mean something under the keys layout.
func (k storedKey) identity() storedKey {
	if k.kind%3 != 2 {
		return storedKey{name: k.name, kind: k.kind % 3}
	}

	return storedKey{name: k.name, member: k.member, kind: 2}
}

// FuzzSegmentKeys holds the keys of the segments under one prefix to: two different things never get one key. A set,
// a metadata hash and a member of the keys layout, of segments whose names are valid (a-z, 0-9, "_", "-": never a
// colon or a brace), have one key only for the same segment, the same kind and the same member. A collision would make
// the members of one segment answer for another.
func FuzzSegmentKeys(f *testing.F) {
	for _, seed := range []struct {
		prefix, nameA, memberA, nameB, memberB string
		kindA, kindB                           uint8
	}{
		{"", "gold", "u1", "gold", "u1", 2, 2},
		{"p:", "a", "b:c", "a-b", "c", 2, 2},
		{"p:", "a", "{x}:meta", "a", "", 2, 1},
		{"p", "a", "", "a", "", 0, 1},
		{"p:{", "a", "}:meta", "a", "", 2, 1},
		{"p:", "a", ":b", "a", "b", 2, 2},
		{"p:", "a_b", "c", "a", "_b:c", 2, 2},
		{"p:", "a", "\x00", "a", "", 2, 2},
		{"", "a", "b", "a:b", "", 2, 2},
	} {
		f.Add(seed.prefix, seed.nameA, seed.memberA, seed.kindA, seed.nameB, seed.memberB, seed.kindB)
	}

	f.Fuzz(func(t *testing.T, prefix, nameA, memberA string, kindA uint8, nameB, memberB string, kindB uint8) {
		if len(prefix)+len(nameA)+len(memberA)+len(nameB)+len(memberB) > 4096 {
			t.Skip()
		}

		if !segment.ValidName(nameA) || !segment.ValidName(nameB) {
			t.Skip()
		}

		left := storedKey{name: nameA, member: memberA, kind: kindA}
		right := storedKey{name: nameB, member: memberB, kind: kindB}

		assert.Equal(t, left.identity() == right.identity(), left.text(prefix) == right.text(prefix),
			"%+v and %+v under %q", left, right, prefix)
	})
}
