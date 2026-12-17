package dynamostore_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/dynamostore"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
)

func errAsFetch(err error) (*objectstore.FetchError, bool) {
	return errors.AsType[*objectstore.FetchError](err)
}

func getFlags(store *dynamostore.Store) error {
	_, err := store.Get(context.Background(), objectstore.GetRequest{Key: deltaKey, Limit: bodyLimit})
	if err != nil {
		return fmt.Errorf("get: %w", err)
	}

	return nil
}

func TestStore_Get_Connection(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		conn string
	}{
		{name: "an unknown connection", conn: "nope"},
		{name: "a connection of another kind", conn: "queue"},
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
					AccessKeyID:     secret.New(accessKey()),
					SecretAccessKey: secret.New(secretKey()),
				},
			}))

			store, err := dynamostore.New(fac, tt.conn, nil)
			require.NoError(t, err)

			fetch, isFetch := errAsFetch(getFlags(store))
			require.True(t, isFetch)
			assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
			assert.False(t, fetch.Retryable)
		})
	}
}

func TestStore_Get_Unreachable(t *testing.T) {
	t.Parallel()

	store := storeOn(t, factoryOn(t, "http://127.0.0.1:1", settings{retry: connection.Retry{MaxAttempts: 1}}))

	err := getFlags(store)
	require.ErrorIs(t, err, dynamostore.ErrUnavailable)

	fetch, isFetch := errAsFetch(err)
	require.True(t, isFetch)
	assert.Equal(t, objectstore.ReasonError, fetch.Reason)
	assert.True(t, fetch.Retryable)
	assert.NotContains(t, err.Error(), "127.0.0.1")
}

// The credentials of the connection sign the call: a wrong key is refused by the service, is not retried and is not
// named in the error.
func TestStore_Get_Credentials(t *testing.T) {
	t.Parallel()

	srv, good := onFactory(t)
	srv.RequireAccessKey(accessKey())

	bad := storeOn(t, factoryOn(t, srv.URL(), settings{accessKey: testsecret.Decode("QUtJQVdST05HS0VZMDAwMDAy")}))

	require.NoError(t, getFlags(good))

	err := getFlags(bad)
	require.ErrorIs(t, err, dynamostore.ErrAccessRefused)

	fetch, isFetch := errAsFetch(err)
	require.True(t, isFetch)
	assert.Equal(t, objectstore.ReasonDenied, fetch.Reason)
	assert.False(t, fetch.Retryable)

	for _, leak := range []string{testsecret.Decode("QUtJQVdST05HS0VZMDAwMDAy"), accessKey(), secretKey(), srv.URL()} {
		assert.NotContains(t, err.Error(), leak)
	}
}

func TestStore_Format(t *testing.T) {
	t.Parallel()

	_, store := onFactory(t)

	for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
		assert.Equal(t, "DynamoDBStore{"+connName+"}", fmt.Sprintf(verb, store))
	}
}

func TestStore_Lifecycle(t *testing.T) {
	t.Parallel()

	_, store := onFactory(t)

	store.CloseIdleConnections()
	require.NoError(t, store.Close(context.Background()))
}
