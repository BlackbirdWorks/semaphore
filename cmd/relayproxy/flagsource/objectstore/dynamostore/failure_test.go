package dynamostore_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/dynamostore"
	"github.com/blackbirdworks/semaphore/internal/connection"
)

func errAsFetch(err error) (*objectstore.FetchError, bool) {
	return errors.AsType[*objectstore.FetchError](err)
}

func TestStore_Get_Connection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		kind string
		conn string
	}{
		{name: "an unknown connection", conn: "nope"},
		{name: "a connection of another kind", conn: "queue", kind: connection.KindSQS},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fac := connection.New()
			require.NoError(t, fac.Set("queue", &connection.AWSSpec{
				Type:   connection.KindSQS,
				Region: "us-east-1", Endpoint: "http://127.0.0.1:1",
				Credentials: connection.Credentials{
					Type:            connection.CredentialsStatic,
					AccessKeyID:     connection.NewSecret(accessKey),
					SecretAccessKey: connection.NewSecret(secretKey),
				},
			}))

			store := dynamostore.New(fac, tt.conn, nil)

			_, err := read(t.Context(), store, keyFlags, "")

			fetch, isFetch := errAsFetch(err)
			require.True(t, isFetch)
			assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
			assert.False(t, fetch.Retryable)
		})
	}
}

func TestStore_Get_Ended(t *testing.T) {
	t.Parallel()

	srv, store := fakeStore(t)
	srv.SetTable(table, itemA)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := read(ctx, store, keyFlags, "")
	require.ErrorIs(t, err, context.Canceled)
	assert.Empty(t, srv.Requests())
}

func TestStore_Get_Unreachable(t *testing.T) {
	t.Parallel()

	dead := dynamostore.New(factoryOn(t, "http://127.0.0.1:1", settings{retry: connection.Retry{MaxAttempts: 1}}),
		connName, nil)

	_, err := read(t.Context(), dead, keyFlags, "")
	require.ErrorIs(t, err, dynamostore.ErrUnavailable)

	fetch, isFetch := errAsFetch(err)
	require.True(t, isFetch)
	assert.Equal(t, objectstore.ReasonError, fetch.Reason)
	assert.True(t, fetch.Retryable)
	assert.NotContains(t, err.Error(), "127.0.0.1")
}

func TestStore_Format(t *testing.T) {
	t.Parallel()

	_, store := fakeStore(t)

	for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
		assert.Equal(t, "DynamoDBStore{"+connName+"}", fmt.Sprintf(verb, store))
	}
}

func TestStore_Lifecycle(t *testing.T) {
	t.Parallel()

	_, store := fakeStore(t)

	store.CloseIdleConnections()
	require.NoError(t, store.Close(context.Background()))
}
