package dynamostore_test

import (
	"bytes"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/dynamostore"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/dynamofake"
)

// The names and secrets of the tests.
const (
	connName = "flags-db"
	table    = "flags"
	keyFlags = "flags.json"
	limit    = 1 << 20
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
		key = accessKey()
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
			AccessKeyID:     secret.New(key),
			SecretAccessKey: secret.New(secretKey()),
		},
	}))

	return fac
}

// onFactory is a store over the single table of a fake, built the way the relay builds it: through the connection
// factory. One attempt per call: a retry is a thing a test asks for.
func onFactory(t *testing.T, opts ...dynamostore.Option) (*dynamofake.Server, *dynamostore.Store) {
	t.Helper()

	srv := dynamofake.New(t)
	srv.CreateTable(deltaTable, singleTable())

	return srv, storeOn(t, factoryOn(t, srv.URL(), settings{retry: connection.Retry{MaxAttempts: 1}}), opts...)
}

// storeOn is a store on the connection of the factory.
func storeOn(t *testing.T, fac *connection.Factory, opts ...dynamostore.Option) *dynamostore.Store {
	t.Helper()

	store, err := dynamostore.New(fac, connName, nil, opts...)
	require.NoError(t, err)

	return store
}

// tracedFactory is a factory whose clients record spans on the providers.
func tracedFactory(t *testing.T, endpoint string, providers tracing.Providers) *connection.Factory {
	t.Helper()

	return factoryOn(t, endpoint, settings{retry: connection.Retry{MaxAttempts: 1}}, connection.WithTracing(providers))
}

// lockedBuffer is a log destination that the goroutines of a test can write.
type lockedBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	got, err := l.buf.Write(p)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.buf.String()
}

func accessKey() string {
	return testsecret.Decode("QUtJQVBMQU5URURLRVkwMDAx")
}

func secretKey() string {
	return testsecret.Decode("cGxhbnRlZC1zZWNyZXQta2V5LTdmM2E=")
}
