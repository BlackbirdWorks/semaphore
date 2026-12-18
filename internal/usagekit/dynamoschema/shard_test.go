package dynamoschema_test

import (
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
)

// referenceShard is the shard as it was first written, with the standard library hash: the stored counters are
// reachable only while Shard gives the same value for every flag key.
func referenceShard(flag string) string {
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(flag))

	return fmt.Sprintf("%0*x", 2, int(hash.Sum32()%dynamoschema.Shards))
}

// randomKey is a flag key of a class: empty, short ASCII, long, any bytes (also bytes that are no UTF-8), or text
// with multibyte letters and the characters of the key syntax.
func randomKey(rng *rand.Rand, class int) string {
	switch class {
	case 0:
		return ""
	case 1:
		return randomFrom(rng, "abcdefghijklmnopqrstuvwxyz-_0123456789", 1+rng.IntN(20))
	case 2:
		return randomFrom(rng, "abcdefghijklmnopqrstuvwxyz-_0123456789", 200+rng.IntN(2000))
	case 3:
		raw := make([]byte, rng.IntN(64))
		for i := range raw {
			raw[i] = byte(rng.IntN(256))
		}

		return string(raw)
	default:
		return randomFrom(rng, "üßΩ😀#%/ .:", 1+rng.IntN(30))
	}
}

func randomFrom(rng *rand.Rand, alphabet string, n int) string {
	letters := []rune(alphabet)

	var out strings.Builder

	for range n {
		_, _ = out.WriteRune(letters[rng.IntN(len(letters))])
	}

	return out.String()
}

// Shard gives, for 20,000 seeded random keys of every class, the value that the standard library hash gave.
func TestShard_MatchesTheStandardLibraryHash(t *testing.T) {
	t.Parallel()

	rng := rand.New(rand.NewPCG(7, 11))

	for i := range 20000 {
		key := randomKey(rng, i%5)

		assert.Equal(t, referenceShard(key), dynamoschema.Shard(key), "key %q", key)
	}
}

// Shard of well known keys: the values are part of the stored format.
func TestShard_StoredValues(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		key  string
		want string
	}{
		{name: "empty", key: "", want: "c5"},
		{name: "a", key: "a", want: "2c"},
		{name: "a flag", key: "new-checkout", want: referenceShard("new-checkout")},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, dynamoschema.Shard(tt.key))
		})
	}
}

func BenchmarkShard(b *testing.B) {
	flags := []string{"new-checkout", "dark-mode", "a-much-longer-flag-key-of-a-big-team/with/a/path", "x"}

	b.ReportAllocs()

	for i := 0; b.Loop(); i++ {
		_ = dynamoschema.Shard(flags[i%len(flags)])
	}
}
