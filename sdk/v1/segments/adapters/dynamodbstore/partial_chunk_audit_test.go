//go:build !docker

package dynamodbstore_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamoproto"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

var errRetryBoom = errors.New("retry batch boom")

type partialBatchAPI struct {
	*fakeDynamo

	splitOnce bool
}

func (p *partialBatchAPI) BatchWriteItem(
	ctx context.Context, input *dynamodb.BatchWriteItemInput, optFns ...func(*dynamodb.Options),
) (*dynamodb.BatchWriteItemOutput, error) {
	if !p.splitOnce {
		p.splitOnce = true

		for table, reqs := range input.RequestItems {
			if len(reqs) <= 1 {
				continue
			}

			// Return the last item unprocessed and write the earlier items without mutating the caller's map.
			left := reqs[len(reqs)-1:]
			sub := &dynamodb.BatchWriteItemInput{
				RequestItems: map[string][]types.WriteRequest{table: reqs[:len(reqs)-1]},
			}

			out, err := p.fakeDynamo.BatchWriteItem(ctx, sub, optFns...)
			if err != nil {
				return nil, err
			}

			out.UnprocessedItems = map[string][]types.WriteRequest{table: left}

			return out, nil
		}
	}

	return p.fakeDynamo.BatchWriteItem(ctx, input, optFns...)
}

func TestStore_Apply_CountsPartiallyWrittenChunk(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		name      string
		wantDone  int64
		stealLock bool
		wantHeld  bool
	}{
		{name: "lock lost on retry keeps confirmed count", stealLock: true, wantDone: 3, wantHeld: false},
		{
			name:      "retry error keeps confirmed count",
			stealLock: false,
			wantDone:  3,
			wantHeld:  true,
			wantErr:   errRetryBoom,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			ref := refOf(segKeys)

			held, err := env.store.Lock(instantCtx(t), ref, ownerA, time.Minute)
			require.NoError(t, err)
			require.True(t, held)

			api := &partialBatchAPI{fakeDynamo: env.fake}
			partialStore, err := dynamodbstore.New(api, "segments")
			require.NoError(t, err)

			stolen := false
			writes := 0

			env.fake.before = func(operation string, _ int) error {
				if operation == opWrite {
					writes++

					if !tt.stealLock && writes == 2 {
						return errRetryBoom
					}
				}

				if tt.stealLock && operation == opUpdate && writes == 1 && !stolen {
					stolen = true
					metaKey := dynamoproto.MetaPK(segKeys) + "\x00" + dynamoproto.SKMeta
					env.fake.items[metaKey][dynamoproto.AttrLockOwner] = str(ownerB)
				}

				return nil
			}

			done, gotHeld, applyErr := partialStore.Apply(instantCtx(t), ref, &store.Change{
				Token: ownerA, TTL: time.Minute, Batches: [][]string{{"a", "b", "c", "d"}},
			})

			if tt.wantErr != nil {
				require.ErrorIs(t, applyErr, tt.wantErr)
			} else {
				require.NoError(t, applyErr)
			}

			assert.Equal(t, tt.wantHeld, gotHeld)
			assert.Equal(t, tt.wantDone, done)
		})
	}
}
