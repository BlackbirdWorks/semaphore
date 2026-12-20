package docstest_test

import (
	"context"
	"sync/atomic"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/retriever"
)

var _ retriever.InitializableRetriever = (*stringRetriever)(nil)

// docs:begin retriever

// stringRetriever serves a flag file that it holds in memory.
type stringRetriever struct {
	flags string
	ready atomic.Bool
}

// Init prepares the retriever. The flagset is nil when the retriever has none.
func (r *stringRetriever) Init(ctx context.Context, _ *string) error {
	logctx.From(ctx).InfoContext(ctx, "string retriever ready")
	r.ready.Store(true)

	return nil
}

// Retrieve returns the content of the flag file.
func (r *stringRetriever) Retrieve(context.Context) ([]byte, error) {
	return []byte(r.flags), nil
}

// Shutdown releases what Init acquired.
func (r *stringRetriever) Shutdown(context.Context) error {
	r.ready.Store(false)

	return nil
}

// Status tells whether the retriever may be used.
func (r *stringRetriever) Status() retriever.Status {
	if r.ready.Load() {
		return retriever.RetrieverReady
	}

	return retriever.RetrieverNotReady
}

// docs:end retriever
