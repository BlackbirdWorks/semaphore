package storebuild_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/storebuild"
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/testhelpers/dynamofake"
)

func TestDynamoDB_Store(t *testing.T) {
	t.Parallel()

	short := bootstrap.Duration(200 * time.Millisecond)

	tests := []struct {
		conn     *bootstrap.DynamoDBConnection
		name     string
		wantBody string
		stall    bool
	}{
		{name: "no timeouts", conn: &bootstrap.DynamoDBConnection{}, wantBody: `{"a":{}}`},
		{
			name: "timeouts without a request timeout", wantBody: `{"a":{}}`,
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

			srv := dynamofake.New(t)
			srv.SetTable("flags", `{"flag":{"S":"a"}}`)

			if tt.stall {
				srv.StallFrom(1)
			}

			fac := connection.New(connection.WithRoundTripper(dynamofake.Transport(t)))
			require.NoError(t, fac.Set("db", &connection.AWSSpec{
				Type:   connection.KindDynamoDB,
				Region: "us-east-1", Endpoint: srv.URL(), Retry: connection.Retry{MaxAttempts: 1},
				Credentials: connection.Credentials{
					Type:            connection.CredentialsStatic,
					AccessKeyID:     connection.NewSecret("AKIATEST"),
					SecretAccessKey: connection.NewSecret("secret"),
				},
			}))

			store := storebuild.DynamoDB(fac, "db", tt.conn, nil)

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
