package evaluate_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/evaluate"
	"github.com/blackbirdworks/semaphore/retriever"
)

// hangingRetriever reads one flag and then never answers the shutdown call: it returns when its context ends.
type hangingRetriever struct {
	shutdownEnded chan error
}

func (hangingRetriever) Retrieve(context.Context) ([]byte, error) {
	return []byte("flag:\n  variations:\n    on: true\n  defaultRule:\n    variation: on\n"), nil
}

func (hangingRetriever) Init(context.Context, *string) error { return nil }

func (hangingRetriever) Status() retriever.Status { return retriever.RetrieverReady }

func (h hangingRetriever) Shutdown(ctx context.Context) error {
	<-ctx.Done()

	err := fmt.Errorf("shutdown: %w", ctx.Err())
	h.shutdownEnded <- err

	return err
}

// A store that never answers the shutdown call holds the command for the shutdown time bound only.
func TestEvaluate_ShutdownIsBounded(t *testing.T) {
	t.Parallel()

	hanging := hangingRetriever{shutdownEnded: make(chan error, 1)}
	//idioms:allow wallclock: measures real wall-clock elapsed duration
	start := time.Now()

	result, err := evaluate.Evaluate(t.Context(), hanging, "yaml", "flag", `{"targetingKey":"u"}`)

	require.NoError(t, err)
	assert.Contains(t, result, "flag")
	assert.Less(t, time.Since(start), evaluate.ShutdownTimeout+10*time.Second)
	assert.ErrorIs(t, <-hanging.shutdownEnded, context.DeadlineExceeded)
}
