package events_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

// openMongoSource builds the entry of kind mongodb on the URI and returns its reader source.
func openMongoSource(t *testing.T, uri string) *events.UsageSource {
	t.Helper()

	cfg, opts := parseDoc(
		t,
		mongoConnections+"exporters:\n  e: {kind: mongodb, connection: db, eventType: usage}\n",
		map[string]string{envMongoURI: uri},
	)

	built, err := events.Builder{Secrets: opts}.Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.Len(t, built, 1)
	require.NotNil(t, built[0].Usage)

	return built[0].Usage
}

// A server that does not answer fails the open with a class: no address, user, password or database in the text.
func TestUsageSource_MongoUnreachable(t *testing.T) {
	t.Parallel()

	source := openMongoSource(t,
		"mongodb://"+mongoUser+":s3cret-mongo-pass@"+unreachableHost+":1/?serverSelectionTimeoutMS=300")

	reader, closer, err := source.Open(t.Context())
	require.ErrorIs(t, err, store.ErrUnavailable)
	assert.Nil(t, reader)
	assert.Nil(t, closer)

	for _, secret := range []string{unreachableHost, "s3cret-mongo-pass", mongoUser} {
		assert.NotContains(t, err.Error(), secret)
	}
}

// An open whose context is over gives the error of the context.
func TestUsageSource_MongoOpenContext(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, closer, err := openMongoSource(t, mongoURI).Open(ctx)
	require.Error(t, err)
	assert.Nil(t, closer)
}

// A URI the driver cannot parse fails the open with no part of the URI in the text.
func TestUsageSource_MongoBadURI(t *testing.T) {
	t.Parallel()

	_, closer, err := openMongoSource(t, "mongodb://"+mongoUser+":s3cret-mongo-pass@h:notaport/").Open(t.Context())
	require.Error(t, err)
	assert.Nil(t, closer)
	assert.NotContains(t, err.Error(), "s3cret-mongo-pass")
}
