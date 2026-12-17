package storebuild_test

import (
	"cmp"
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/dynamostore"
	"github.com/blackbirdworks/semaphore/internal/relay/storebuild"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
	"github.com/blackbirdworks/semaphore/testhelpers/dynamofake"
)

const wantOne = `{"a":{}}`

func TestDynamoDB_Store(t *testing.T) {
	t.Parallel()

	short := bootstrap.Duration(200 * time.Millisecond)

	tests := []struct {
		conn     *bootstrap.DynamoDBConnection
		name     string
		table    string
		wantBody string
		stall    bool
	}{
		{name: "no timeouts", conn: &bootstrap.DynamoDBConnection{}, wantBody: wantOne},
		{
			name: "table is the table of the connection", conn: &bootstrap.DynamoDBConnection{Table: "my_flags"},
			table: "my_flags", wantBody: wantOne,
		},
		{
			name: "timeouts without a request timeout", wantBody: wantOne,
			conn: &bootstrap.DynamoDBConnection{Timeouts: &bootstrap.Timeouts{}},
		},
		{
			name: "timeouts.request is the deadline of a page", stall: true,
			conn: &bootstrap.DynamoDBConnection{Timeouts: &bootstrap.Timeouts{Request: &short}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			table := cmp.Or(tt.table, "semaphore_flags")

			srv := dynamofake.New(t)
			srv.CreateFlagTable(table)
			require.NoError(t, srv.PutFlag(table, "flags", "a", `{}`, 1000))

			if tt.stall {
				srv.StallFrom(1)
			}

			fac := connection.New(connection.WithRoundTripper(dynamofake.Transport(t)))
			require.NoError(t, fac.Set("db", &connection.AWSSpec{
				Type:   connection.KindDynamoDB,
				Region: "us-east-1", Endpoint: srv.URL(), Retry: connection.Retry{MaxAttempts: 1},
				Credentials: connection.Credentials{
					Type:            connection.CredentialsStatic,
					AccessKeyID:     secret.New(testsecret.Decode("QUtJQVRFU1Q=")),
					SecretAccessKey: secret.New(testsecret.Decode("c2VjcmV0")),
				},
			}))

			store, err := storebuild.DynamoDB(fac, "db", tt.conn, nil)
			require.NoError(t, err)

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: "flags.json", Limit: 1 << 20})
			if tt.stall {
				require.ErrorIs(t, err, context.DeadlineExceeded)

				return
			}

			require.NoError(t, err)
			assert.JSONEq(t, tt.wantBody, string(obj.Bytes))
		})
	}
}

func TestDynamoDB_TableRefused(t *testing.T) {
	t.Parallel()

	_, err := storebuild.DynamoDB(connection.New(), "db", &bootstrap.DynamoDBConnection{Table: "a b"}, nil)
	require.ErrorIs(t, err, dynamostore.ErrTableRefused)
	assert.Contains(t, err.Error(), "connections.db")
}
