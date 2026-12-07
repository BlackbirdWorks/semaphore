package keysync_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
)

func TestSetKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name, prefix, want string
	}{
		{name: "a prefix", prefix: "goff:", want: "goff::updated"},
		{name: "no prefix", prefix: "", want: ":updated"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, keysync.SetKey(tt.prefix))
		})
	}
}

func TestSnapshot_Wanted(t *testing.T) {
	t.Parallel()

	const (
		now     = int64(1_000_000)
		overlap = time.Minute
	)

	held := map[string]int64{"old": 100, "moved": 100, "recent": now - 1000, "zero": 0}
	snap := keysync.Snapshot{StoreNow: now, Members: []keysync.Member{
		{Key: "p:new", Score: 200},
		{Key: "p:old", Score: 100},
		{Key: "p:moved", Score: 300},
		{Key: "p:recent", Score: now - 1000},
		{Key: "p:zero", Score: 0},
		{Key: "q:other", Score: 500},
	}}

	got := snap.Wanted("p:", overlap, func(name string) (int64, bool) {
		score, ok := held[name]

		return score, ok
	})

	keys := make([]string, 0, len(got))
	for _, member := range got {
		keys = append(keys, member.Key)
	}

	assert.Equal(t, []string{"p:new", "p:moved", "p:recent", "p:zero"}, keys,
		"what is new, moved, recent or without a time; an old, unchanged member and one outside the prefix are skipped")
}

func TestSnapshot_ScoresPresentRead(t *testing.T) {
	t.Parallel()

	snap := keysync.Snapshot{
		Count:    2,
		StoreNow: 5,
		Members:  []keysync.Member{{Key: "p:a", Score: 7}, {Key: "x", Score: 1}},
	}

	assert.Equal(t, map[string]int64{"a": 7}, snap.Scores("p:"))
	assert.True(t, snap.Present())
	assert.False(t, keysync.Snapshot{}.Present())

	read := snap.Read([]deltaset.Item{{Key: "a"}}, true)
	assert.Equal(t, deltaset.Read{
		Items: []deltaset.Item{{Key: "a"}}, Count: 2, HasCount: true, StoreNow: 5, HasStoreNow: true,
	}, read)
	assert.False(t, keysync.Snapshot{}.Read(nil, false).HasStoreNow)
}

func TestDefinition(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		value   string
		want    string
	}{
		{name: "compacted", value: "{ \"a\": 1 }", want: `{"a":1}`},
		{name: "not json", value: "{", wantErr: storekit.ErrFlagNotJSON},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := keysync.Definition([]byte(tt.value))
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, string(got))
		})
	}
}

func TestDocument(t *testing.T) {
	t.Parallel()

	live := []deltaset.Item{{Key: "a", Definition: []byte(`{"v":1}`)}, {Key: "b", Definition: []byte(`{"v":2}`)}}

	tests := []struct {
		wantErr error
		name    string
		want    string
		live    []deltaset.Item
		limit   int64
	}{
		{name: "two flags", live: live, limit: 1000, want: `{"a":{"v":1},"b":{"v":2}}`},
		{name: "none", limit: 1000, want: `{}`},
		{name: "over the limit", live: live, limit: 5, wantErr: objectstore.ErrTooLarge},
		{name: "not json", live: []deltaset.Item{{Key: "a", Definition: []byte("{")}}, limit: 1000,
			wantErr: storekit.ErrFlagNotJSON},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := keysync.Document(tt.live, tt.limit)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, string(got))
		})
	}
}
