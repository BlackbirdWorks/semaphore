package dynamostore_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/dynamostore"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/dynamofake"
)

// The names and secrets of the tests.
const (
	connName  = "flags-db"
	table     = "flags"
	keyFlags  = "flags.json"
	limit     = 1 << 20
	accessKey = "AKIAPLANTEDKEY0001"
	secretKey = "planted-secret-key-7f3a"

	wantOneFlag = `{"a":{}}`
	itemA       = `{"flag":{"S":"a"}}`
)

// settings adjusts the spec of a connection.
type settings struct {
	accessKey   string
	connectName string
	retry       connection.Retry
}

// factoryOn is a factory with one DynamoDB connection on the endpoint, signed with the planted credentials.
func factoryOn(t *testing.T, endpoint string, set settings, opts ...connection.Option) *connection.Factory {
	t.Helper()

	key := set.accessKey
	if key == "" {
		key = accessKey
	}

	name := set.connectName
	if name == "" {
		name = connName
	}

	fac := connection.New(append([]connection.Option{connection.WithRoundTripper(dynamofake.Transport(t))}, opts...)...)
	require.NoError(t, fac.Set(name, &connection.AWSSpec{
		Type:     connection.KindDynamoDB,
		Region:   "us-east-1",
		Endpoint: endpoint,
		Retry:    set.retry,
		Credentials: connection.Credentials{
			Type:            connection.CredentialsStatic,
			AccessKeyID:     connection.NewSecret(key),
			SecretAccessKey: connection.NewSecret(secretKey),
		},
	}))

	return fac
}

// fakeStore starts a fake and a store on it. One attempt per call: a retry is a thing a test asks for.
func fakeStore(t *testing.T) (*dynamofake.Server, *dynamostore.Store) {
	t.Helper()

	srv := dynamofake.New(t)

	return srv, dynamostore.New(
		factoryOn(t, srv.URL(), settings{retry: connection.Retry{MaxAttempts: 1}}),
		connName,
		nil,
	)
}

// read is one Get at the size limit of the tests.
func read(ctx context.Context, store *dynamostore.Store, key, etag string) (objectstore.Object, error) {
	got, err := store.Get(ctx, objectstore.GetRequest{Key: key, ETag: etag, Limit: limit})
	if err != nil {
		return got, fmt.Errorf("get: %w", err)
	}

	return got, nil
}

// tracedFactory is a factory whose clients record spans on the providers.
func tracedFactory(t *testing.T, endpoint string, providers tracing.Providers) *connection.Factory {
	t.Helper()

	return factoryOn(t, endpoint, settings{retry: connection.Retry{MaxAttempts: 1}}, connection.WithTracing(providers))
}

// fastRetry is one retry with no wait worth the name.
func fastRetry() connection.Retry {
	return connection.Retry{MaxAttempts: 2, MaxBackoff: time.Millisecond}
}

// fakeStoreWith is fakeStore with options of the store.
func fakeStoreWith(t *testing.T, opts ...dynamostore.Option) (*dynamofake.Server, *dynamostore.Store) {
	t.Helper()

	srv := dynamofake.New(t)

	return srv, dynamostore.New(
		factoryOn(t, srv.URL(), settings{retry: connection.Retry{MaxAttempts: 1}}), connName, nil, opts...,
	)
}
