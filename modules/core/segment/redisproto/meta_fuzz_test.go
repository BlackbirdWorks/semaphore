package redisproto_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
)

const (
	fuzzMetaSeparator = "\x1f"
	fuzzMetaRecord    = "version\x1f3\x1fupdatedAt\x1f2026-01-01T00:00:00Z\x1flayout\x1fset\x1fmode\x1fsnapshot"
)

// FuzzDecodeMeta holds the decoder of a metadata reply to what a reader relies on: a reply that is not a
// complete record is redisproto.ErrBadMeta, never a panic and never a half-filled record; a record that decodes has
// every required field by name and a time in UTC.
func FuzzDecodeMeta(f *testing.F) {
	for _, seed := range []string{
		"version\x1f3\x1fupdatedAt\x1f2026-01-01T00:00:00Z\x1flayout\x1fset\x1fmode\x1fsnapshot",
		"version\x1f3\x1fupdatedAt\x1f2026-01-01T00:00:00Z\x1flayout\x1fset\x1fmode\x1fsnapshot\x1fmembers\x1f12",
		"version\x1f3\x1fversion\x1f4\x1fupdatedAt\x1f2026-01-01T00:00:00Z\x1flayout\x1fset",
		"version\x1f3\x1fupdatedAt\x1f2026-01-01T00:00:00+02:00\x1flayout\x1fset\x1fmode\x1fx\x1fepoch\x1fe1",
		"version\x1f-1\x1fupdatedAt\x1fnow\x1flayout\x1f\x1fmode\x1f",
		"version\x1f99999999999999999999\x1fupdatedAt\x1f2026-01-01T00:00:00Z",
		"version", "", "a\x1fb\x1fc",
		"members\x1f1\x1fmembers\x1f2\x1fmembers\x1f3\x1fmembers\x1f4\x1fmembers\x1f5",
		"layout\x1fset\x1flayout\x1fset\x1flayout\x1fset\x1flayout\x1fset",
	} {
		f.Add(seed, false)
		f.Add(seed, true)
	}

	f.Fuzz(func(t *testing.T, raw string, behindRecord bool) {
		if len(raw) > 4096 {
			t.Skip()
		}

		pairs := strings.Split(raw, fuzzMetaSeparator)
		if behindRecord {
			// a complete record with the fuzz input after it, so that the accepted branch is reached often: the input
			// may repeat, override or break a field
			pairs = append(strings.Split(fuzzMetaRecord, fuzzMetaSeparator), pairs...)
		}

		meta, err := redisproto.DecodeMeta(pairs)
		if err != nil {
			require.ErrorIs(t, err, redisproto.ErrBadMeta)
			assert.Equal(t, redisproto.Meta{}, meta, "a refused reply fills a record")

			return
		}

		seen := map[string]int{}
		last := map[string]string{}

		for i := 0; i+1 < len(pairs); i += 2 {
			seen[pairs[i]]++
			last[pairs[i]] = pairs[i+1]
		}

		assert.Equal(t, last[redisproto.MetaFieldMode], meta.Mode, "the mode is not the last one of the reply")
		assert.Equal(t, last[redisproto.MetaFieldLayout], meta.Layout, "the layout is not the last one of the reply")
		assert.Equal(t, seen[redisproto.MetaFieldMembers] > 0, meta.HasMembers)

		for _, name := range []string{
			redisproto.MetaFieldVersion, redisproto.MetaFieldUpdatedAt, redisproto.MetaFieldLayout,
			redisproto.MetaFieldMode,
		} {
			assert.Positive(t, seen[name], "an accepted reply lacks the field %q", name)
		}

		assert.Equal(t, "UTC", meta.UpdatedAt.Location().String())
	})
}
