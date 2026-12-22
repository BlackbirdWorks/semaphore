package mongodbretriever_test

import (
	"context"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/retriever/mongodbretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

func TestRetriever_CursorFailsMidway(t *testing.T) {
	t.Parallel()

	server := mongofake.New(t)

	// more documents than one batch: the rest comes with a getMore
	docs := make([]bson.D, 0, 150)
	for i := range 150 {
		docs = append(
			docs,
			bson.D{{Key: "flag", Value: fmt.Sprintf("flag-%03d", i)}, {Key: "variations", Value: bson.D{}}},
		)
	}

	server.Set("db", "flags", docs...)
	server.InjectOn("getMore", mongofake.FaultError)

	r := &mongodbretriever.Retriever{URI: server.URI(), Database: "db", Collection: "flags"}
	ctx := logctx.With(context.Background(), slog.New(slog.DiscardHandler))

	require.NoError(t, r.Init(ctx, nil))
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = r.Shutdown(context.Background()) })

	got, err := r.Retrieve(ctx)
	require.Error(t, err, "a cursor that failed after the first batch must not return the flags read so far")
	assert.Nil(t, got)

	server.InjectOn("getMore", mongofake.FaultNone)

	got, err = r.Retrieve(ctx)
	require.NoError(t, err)
	assert.Contains(t, string(got), "flag-149")
}
