package mongodbretriever_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/retriever/mongodbretriever"
)

func Test_MongoDBRetriever_Retrieve_NotInitialized(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		retriever *mongodbretriever.Retriever
		wantErr   string
	}{
		{
			name:      "should return an error when Init was not called",
			retriever: &mongodbretriever.Retriever{},
			wantErr:   "database connection is not initialized",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := tt.retriever.Retrieve(context.Background())
			assert.Nil(t, got)
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func Test_MongoDBRetriever_Init_RedactsURICredentials(t *testing.T) {
	t.Parallel()

	secret := testsecret.Decode("Q0FOQVJZLW1vbmdvLXBhc3MtN2E5Yw==")
	mdb := mongodbretriever.Retriever{
		URI: "mongodb://admin:" + secret + "@127.0.0.1:badport/flags?authSource=admin",
	}

	err := mdb.Init(t.Context(), nil)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), secret)
}
