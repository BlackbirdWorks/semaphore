package mongoexporter_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/exporter/mongoexporter"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/mongostore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

var errNoFind = errors.New("not asked")

// The exporter and the reader accept the same key prefixes: a prefix one of them takes and the other refuses would
// write collections the reader can never open.
func TestKeyPrefix_ReaderAgrees(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		prefix string
	}{
		{name: "empty takes the default", prefix: ""},
		{name: "plain", prefix: "usage"},
		{name: "with a dot", prefix: "x.y"},
		{name: "with a dollar", prefix: "a$b"},
		{name: "the longest", prefix: strings.Repeat("p", mongoexporter.MaxKeyPrefix)},
		{name: "one too long", prefix: strings.Repeat("p", mongoexporter.MaxKeyPrefix+1)},
		{name: "a NUL", prefix: "a\x00"},
		{name: "non-ASCII", prefix: "é"},
	}

	noFind := func(context.Context, string, bson.D, *options.FindOptionsBuilder) (*mongo.Cursor, error) {
		return nil, errNoFind
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			wrote := mongoexporter.CheckKeyPrefix(tt.prefix)
			_, read := mongostore.New(noFind, mongostore.WithKeyPrefix(tt.prefix))

			assert.Equal(t, wrote == nil, read == nil, "the exporter says %v, the reader says %v", wrote, read)
		})
	}

	assert.Equal(t, mongoexporter.DefaultKeyPrefix, mongostore.DefaultKeyPrefix)
}

// A server that cannot be reached is unavailable for the reader, as for the exporter, and no address is in the error.
func TestStore_NoServer(t *testing.T) {
	t.Parallel()

	client, err := mongo.Connect(options.Client().
		ApplyURI("mongodb://nobody-secret-host.invalid:27017/?serverSelectionTimeoutMS=300"))
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = client.Disconnect(context.WithoutCancel(t.Context())) })

	reader, err := mongostore.New(
		mongostore.DatabaseFind(client.Database("usage")),
		mongostore.WithNow(now),
	)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	_, err = reader.LastUsed(ctx, "s", nil)
	require.ErrorIs(t, err, store.ErrUnavailable)
	assert.NotContains(t, err.Error(), "secret-host")
}
