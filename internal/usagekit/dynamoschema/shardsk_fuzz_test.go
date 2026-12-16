package dynamoschema_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
)

// FuzzParseAggShardSK holds the reader of an aggregate sort key to the writer: no panic; a key it accepts is a shard of
// two lower-case hex digits and a part that is not negative, and writing that shard and part gives the same key back
// (no second text reads as the same item).
func FuzzParseAggShardSK(f *testing.F) {
	for _, seed := range []string{
		"0a", "ff", "0a#1", "0a#2", "0a#0", "0a#01", "0a#-1", "0a#+1", "0A", "0g", "a", "0a0", "0a#", "#1", "",
		"0a#1#2", "0a#99999999999999999999", "0a#1 ", "\x00\x00", "claim", "marker",
	} {
		f.Add(seed)
	}

	f.Fuzz(func(t *testing.T, sortKey string) {
		shard, part, ok := dynamoschema.ParseAggShardSK(sortKey)
		if !ok {
			assert.Empty(t, shard)
			assert.Zero(t, part)

			return
		}

		assert.Len(t, shard, 2)
		assert.Empty(t, strings.Trim(shard, "0123456789abcdef"), "the shard is not lower-case hex")
		assert.GreaterOrEqual(t, part, 0)
		assert.Equal(t, sortKey, dynamoschema.AggShardSK(shard, part), "the key does not round trip")
	})
}
