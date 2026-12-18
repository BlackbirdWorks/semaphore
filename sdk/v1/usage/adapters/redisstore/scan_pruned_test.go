package redisstore_test

import (
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/redisstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/respfake"
)

// TestStore_Scan_cursorPrunedBetweenScoreAndRank: ZSCORE and ZRANK of the cursor member are not one step: a prune that
// removes the member between them makes ZRANK answer nil. That is a member that is gone, not a bad reply.
func TestStore_Scan_cursorPrunedBetweenScoreAndRank(t *testing.T) {
	t.Parallel()

	const (
		cursorAt = 10
		nilReply = "$-1\r\n"
	)

	tests := []struct {
		name    string
		replies map[string]string
	}{
		{
			name: "score still there, rank gone",
			replies: map[string]string{
				"ZSCORE": "$2\r\n10\r\n", "ZRANK": nilReply, "ZCOUNT": ":0\r\n",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := redis.NewClient(&redis.Options{
				Addr:     respfake.ServeByCommand(t, respfake.HelloRESP2, "*0\r\n", tt.replies),
				Protocol: 2, DisableIdentity: true, MaxRetries: -1, ReadTimeout: 2 * time.Second,
			})
			t.Cleanup(func() { assert.NoError(t, client.Close()) })

			reader, err := redisstore.New(client)
			require.NoError(t, err)

			_, err = reader.Scan(t.Context(), "s", time.Unix(100, 0), store.Page{
				Limit: 5, Cursor: store.EncodeCursor("s", cursorAt, "f"),
			})
			assert.NotErrorIs(t, err, store.ErrUnexpectedReply)
		})
	}
}
