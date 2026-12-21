package s3retrieverv2_test

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/retriever"
	"github.com/blackbirdworks/semaphore/retriever/s3retrieverv2"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

// Status can be read while a Retrieve sets the status: the manager reads it from the poll while a forced refresh
// runs. Under -race the unsynchronised read fails.
func TestRetriever_StatusWhileRetrieving(t *testing.T) {
	t.Parallel()

	r := &s3retrieverv2.Retriever{}

	var wg sync.WaitGroup

	for range 4 {
		wg.Go(func() {
			for range 50 {
				_, err := r.Retrieve(t.Context())
				testhelpers.LogError(t, err)
			}
		})
		wg.Go(func() {
			for range 50 {
				_ = r.Status()
			}
		})
	}

	wg.Wait()
	assert.Equal(t, retriever.RetrieverError, r.Status())
}
