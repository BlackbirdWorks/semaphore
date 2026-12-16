package redisproto_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
)

// FuzzDecodeMetaReply holds the decoder of an HMGET reply of the metadata hash to what a reader relies on: any values
// and presence marks give a reply or redisproto.ErrBadMeta and never a panic; a refused reply is empty and not
// found; a hash with no field is not found; one with only the pending mark is found with a zero Meta; an accepted
// reply agrees with redisproto.DecodeMeta on the same fields.
func FuzzDecodeMetaReply(f *testing.F) {
	const record = "3\x1f2026-01-01T00:00:00Z\x1f12\x1fset\x1fsnapshot\x1f1"

	f.Add(record, uint8(0b111111))
	f.Add(record, uint8(0b011111))
	f.Add(record, uint8(0b100000))
	f.Add(record, uint8(0))
	f.Add(record, uint8(0b101111))
	f.Add("x\x1fy\x1fz\x1fa\x1fb\x1fc", uint8(0b111111))
	f.Add("-1\x1fnow\x1f-5\x1f\x1f\x1f", uint8(0b111111))
	f.Add("", uint8(0b001111))

	f.Fuzz(func(t *testing.T, raw string, mask uint8) {
		if len(raw) > 4096 {
			t.Skip()
		}

		fields := redisproto.MetaReadFields()
		values := splitValues(raw, len(fields))
		present := make([]bool, len(fields))
		pairs := []string{}
		pending := false

		for i := range fields {
			present[i] = mask&(1<<i) != 0
			if !present[i] {
				continue
			}

			if fields[i] == redisproto.MetaFieldPending {
				pending = true

				continue
			}

			pairs = append(pairs, fields[i], values[i])
		}

		reply, found, err := redisproto.DecodeMetaReply(values, present)
		if err != nil {
			require.ErrorIs(t, err, redisproto.ErrBadMeta)
			assert.False(t, found, "a refused reply is found")
			assert.Equal(t, redisproto.MetaReply{}, reply, "a refused reply fills a record")

			return
		}

		assert.Equal(t, pending, reply.Pending)

		if len(pairs) == 0 {
			assert.Equal(t, pending, found, "only the pending mark makes a hash found")
			assert.Equal(t, redisproto.Meta{}, reply.Meta)

			return
		}

		assert.True(t, found)

		meta, metaErr := redisproto.DecodeMeta(pairs)
		require.NoError(t, metaErr, "DecodeMetaReply accepts what DecodeMeta refuses")
		assert.Equal(t, meta, reply.Meta)
	})
}

// splitValues cuts raw at the unit separator into exactly n values (the last ones empty when raw has fewer).
func splitValues(raw string, n int) []string {
	values := make([]string, n)
	start, idx := 0, 0

	for i := 0; i <= len(raw) && idx < n; i++ {
		if i == len(raw) || raw[i] == '\x1f' {
			values[idx] = raw[start:i]
			idx++
			start = i + 1
		}
	}

	return values
}
