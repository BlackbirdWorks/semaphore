package dynamoitems_test

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/internal/dynamoitems"
)

const table = "usage"

var errTask = errors.New("task failed")
var errCancelCause = errors.New("shutting down")

// unprocessedClient answers every BatchGetItem with the keys it was sent as unprocessed, and counts the calls.
type unprocessedClient struct {
	onCall func(call int)
	calls  int
	mu     sync.Mutex
}

func (*unprocessedClient) Query(
	context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	return &dynamodb.QueryOutput{}, nil
}

func (c *unprocessedClient) BatchGetItem(
	_ context.Context, input *dynamodb.BatchGetItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.BatchGetItemOutput, error) {
	c.mu.Lock()
	c.calls++
	call := c.calls
	c.mu.Unlock()

	if c.onCall != nil {
		c.onCall(call)
	}

	return &dynamodb.BatchGetItemOutput{
		UnprocessedKeys: map[string]types.KeysAndAttributes{table: input.RequestItems[table]},
	}, nil
}

func oneKey() []dynamoitems.Item {
	return []dynamoitems.Item{{"pk": &types.AttributeValueMemberS{Value: "a"}}}
}

// The waits between the repeats of a chunk go through the Wait seam: five repeats, each wait in the upper half of
// 25 ms doubled each time, and no real time passes.
func TestReader_GetChunkBackoff(t *testing.T) {
	t.Parallel()

	client := &unprocessedClient{}

	var waits []time.Duration

	reader := dynamoitems.Reader{
		Client: client, Table: table,
		Wait: func(_ context.Context, d time.Duration) error {
			waits = append(waits, d)

			return nil
		},
	}

	err := reader.GetChunk(t.Context(), oneKey(), true, func(dynamoitems.Item) {})
	require.ErrorIs(t, err, dynamoitems.ErrUnprocessed)
	assert.Equal(t, dynamoitems.MaxBatchRounds, client.calls, "the first send and five repeats")
	require.Len(t, waits, dynamoitems.MaxBatchRounds-1)

	ceiling := dynamoitems.BatchPause

	for i, got := range waits {
		assert.GreaterOrEqual(t, got, ceiling/2, "wait %d", i+1)
		assert.LessOrEqual(t, got, ceiling, "wait %d", i+1)

		ceiling *= 2
	}
}

// Without a Wait the waits are real but end with the context, and no repeat is sent after it.
func TestReader_GetChunkStopsWithItsContext(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	client := &unprocessedClient{onCall: func(int) { cancel() }}
	reader := dynamoitems.Reader{Client: client, Table: table}

	err := reader.GetChunk(ctx, oneKey(), true, func(dynamoitems.Item) {})
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 1, client.calls)
}

// A context cancelled with a cause of its own still gives [context.Canceled] from the retry wait, as it always did.
func TestReader_GetChunkWaitKeepsTheContextErrorWithACause(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)

	client := &unprocessedClient{onCall: func(int) { cancel(errCancelCause) }}
	reader := dynamoitems.Reader{Client: client, Table: table}

	err := reader.GetChunk(ctx, oneKey(), true, func(dynamoitems.Item) {})
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 1, client.calls)
}

// goroutineOf is the stack of the goroutine that calls it.
func goroutineOf() string {
	buf := make([]byte, 1<<14)

	return string(buf[:runtime.Stack(buf, false)])
}

// One task runs in the caller (no goroutine of the group), with its error and its panic handled as for many tasks;
// several tasks run in goroutines of their own.
func TestRunAll(t *testing.T) {
	t.Parallel()

	t.Run("one task runs inline", func(t *testing.T) {
		t.Parallel()

		var stack string

		err := dynamoitems.RunAll(t.Context(), []func(context.Context) error{
			func(context.Context) error {
				stack = goroutineOf()

				return nil
			},
		})
		require.NoError(t, err)
		assert.NotContains(t, stack, "sync.(*WaitGroup).Go", "no goroutine was started")
	})

	t.Run("several tasks run in goroutines", func(t *testing.T) {
		t.Parallel()

		stacks := make([]string, 3)
		tasks := make([]func(context.Context) error, len(stacks))

		for i := range tasks {
			tasks[i] = func(context.Context) error {
				stacks[i] = goroutineOf()

				return nil
			}
		}

		require.NoError(t, dynamoitems.RunAll(t.Context(), tasks))

		for _, stack := range stacks {
			assert.Contains(t, stack, "sync.(*WaitGroup).Go", "a goroutine of the group")
		}
	})

	t.Run("the error of the one task", func(t *testing.T) {
		t.Parallel()

		err := dynamoitems.RunAll(t.Context(), []func(context.Context) error{
			func(context.Context) error { return errTask },
		})
		require.ErrorIs(t, err, errTask)
	})

	t.Run("a panic of the one task is an error", func(t *testing.T) {
		t.Parallel()

		err := dynamoitems.RunAll(t.Context(), []func(context.Context) error{
			func(context.Context) error { panic("boom") },
		})
		require.Error(t, err)
		assert.NotContains(t, err.Error(), "boom")
	})

	t.Run("an ended context runs nothing", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		ran := false
		err := dynamoitems.RunAll(ctx, []func(context.Context) error{func(context.Context) error {
			ran = true

			return nil
		}})
		require.ErrorIs(t, err, context.Canceled)
		assert.False(t, ran)
	})

	t.Run("a context that ends during the only task is its error even when the task succeeds", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		err := dynamoitems.RunAll(ctx, []func(context.Context) error{func(context.Context) error {
			cancel()

			return nil
		}})
		require.ErrorIs(t, err, context.Canceled)
	})
}
