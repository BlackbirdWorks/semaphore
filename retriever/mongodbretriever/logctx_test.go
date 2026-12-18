package mongodbretriever_test

import (
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/retriever/mongodbretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// A line of a retrieve goes to the logger of the context of the call, with the attributes that logger carries; a
// context without a logger logs to the default logger and does not panic.
func TestRetriever_Retrieve_LogsThroughTheContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		withLogger bool
	}{
		{name: "the context carries a logger", withLogger: true},
		{name: "the context carries no logger"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := mongofake.New(t)
			srv.Set(fakeDatabase, fakeCollection, bson.D{{Key: fieldID, Value: "a"}, {Key: "other", Value: 1}})

			r := &mongodbretriever.Retriever{URI: srv.URI(), Database: fakeDatabase, Collection: fakeCollection}
			require.NoError(t, r.Init(t.Context(), nil))
			t.Cleanup(func() { assert.NoError(t, r.Shutdown(t.Context())) })

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			ctx := t.Context()

			if tt.withLogger {
				ctx = logctx.With(ctx, logger.With(slog.String("probe", "mongo")))
			}

			_, err := r.Retrieve(ctx)
			require.NoError(t, err)

			if !tt.withLogger {
				assert.Zero(t, logs.Len())

				return
			}

			entries := logs.FilterMessage("no 'flag' entry found").All()
			require.Len(t, entries, 1, logs.Dump())
			assert.Equal(t, "mongo", entries[0].ContextMap()["probe"])
		})
	}
}
