package mongodbretriever_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/mongodbretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

const (
	fakeDatabase   = "flagdb"
	fakeCollection = "flags"
	fieldID        = "_id"
	fieldFlag      = "flag"
)

func TestRetriever_FakeServer_Retrieve(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		want    string
		wantErr string
		docs    []bson.D
		fault   mongofake.Fault
		cancel  bool
	}{
		{
			name: "a document becomes a flag named by its flag field",
			docs: []bson.D{{
				{Key: fieldID, Value: "a"}, {Key: fieldFlag, Value: "f1"},
				{Key: "variations", Value: bson.D{{Key: "on", Value: true}}},
			}},
			want: `{"f1":{"_id":"a","variations":{"on":true}}}`,
		},
		{
			name: "a missing collection gives an empty file",
			want: `{}`,
		},
		{
			name: "documents without a string flag field are ignored",
			docs: []bson.D{
				{{Key: fieldID, Value: "a"}, {Key: "other", Value: 1}},
				{{Key: fieldID, Value: "b"}, {Key: fieldFlag, Value: 7}},
				{{Key: fieldID, Value: "c"}, {Key: fieldFlag, Value: "ok"}},
			},
			want: `{"ok":{"_id":"c"}}`,
		},
		{
			name:    "a failing find is an error",
			docs:    []bson.D{{{Key: fieldID, Value: "a"}, {Key: fieldFlag, Value: "f"}}},
			fault:   mongofake.FaultError,
			wantErr: "find MongoDB documents",
		},
		{
			name:    "a cancelled context is an error",
			cancel:  true,
			wantErr: "find MongoDB documents",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := mongofake.New(t)
			if tt.docs != nil {
				srv.Set(fakeDatabase, fakeCollection, tt.docs...)
			}

			srv.Inject(tt.fault)

			r := &mongodbretriever.Retriever{URI: srv.URI(), Database: fakeDatabase, Collection: fakeCollection}
			require.NoError(t, r.Init(t.Context(), nil))
			assert.Equal(t, retriever.RetrieverReady, r.Status())

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			if tt.cancel {
				cancel()
			}

			got, err := r.Retrieve(ctx)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
				assert.JSONEq(t, tt.want, string(got))
			}

			require.NoError(t, r.Shutdown(context.WithoutCancel(t.Context())))
			assert.Equal(t, retriever.RetrieverNotReady, r.Status())
		})
	}
}

func TestRetriever_FakeServer_InitFails(t *testing.T) {
	t.Parallel()

	r := &mongodbretriever.Retriever{URI: "not-a-mongodb-uri", Database: fakeDatabase, Collection: fakeCollection}

	require.ErrorContains(t, r.Init(t.Context(), nil), "connecting to MongoDB")
	assert.Equal(t, retriever.RetrieverError, r.Status())
}

func TestRetriever_Status_BeforeInit(t *testing.T) {
	t.Parallel()

	var missing *mongodbretriever.Retriever

	assert.Equal(t, retriever.RetrieverNotReady, missing.Status())
	assert.Equal(t, retriever.RetrieverNotReady, (&mongodbretriever.Retriever{}).Status())
}
