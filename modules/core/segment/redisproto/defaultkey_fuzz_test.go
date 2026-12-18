package redisproto_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
)

// FuzzDefaultKey holds the default key of a segment to what a writer and a reader rely on: the key of a set segment
// differs for two names, the key of a keys segment is never the key of a set segment, and the member keys of one
// segment never start with the key of another when the names hold no colon (a segment name never does).
func FuzzDefaultKey(f *testing.F) {
	for _, seed := range [][3]string{
		{"", "vip", "beta"},
		{"p:", "vip", "vip2"},
		{"semaphore:segment:", "a", "a:b"},
		{"p", "a}", "a"},
		{"p{", "{x", "x}"},
		{"", "", "a"},
		{"p:", "a-b", "a_b"},
		{"p:", "a", "a"},
		{"\xff", "é", "e"},
		{"a:", "b", "b:c"},
	} {
		f.Add(seed[0], seed[1], seed[2])
	}

	f.Fuzz(func(t *testing.T, prefix, left, right string) {
		if len(prefix)+len(left)+len(right) > 4096 {
			t.Skip()
		}

		setLeft := redisproto.DefaultKey(prefix, left, segment.LayoutSet)
		setRight := redisproto.DefaultKey(prefix, right, segment.LayoutSet)
		keysLeft := redisproto.DefaultKey(prefix, left, segment.LayoutKeys)
		keysRight := redisproto.DefaultKey(prefix, right, segment.LayoutKeys)

		assert.Equal(t, left == right, setLeft == setRight, "set keys of %q and %q", left, right)
		assert.NotEqual(t, setLeft, keysLeft, "a set key and a keys prefix are the same for %q", left)
		assert.NotEqual(t, setLeft, keysRight, "a set key and a keys prefix are the same")
		assert.True(t, strings.HasSuffix(setLeft, "}"), "set key %q is not closed", setLeft)
		assert.True(t, strings.HasSuffix(keysLeft, ":"), "keys prefix %q is not closed", keysLeft)

		if strings.Contains(left, ":") || strings.Contains(right, ":") {
			return
		}

		assert.Equal(t, left == right, strings.HasPrefix(keysRight, keysLeft),
			"member keys of %q and %q collide", left, right)
	})
}
