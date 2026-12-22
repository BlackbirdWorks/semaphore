//go:build !docker

package dynamodbstore_test

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/sdk/v1/segments/adapters/dynamodbstore"
)

type pagedCountAPI struct {
	*fakeDynamo

	pages []struct {
		count int32
		more  bool
	}
	idx int
}

func (p *pagedCountAPI) Query(
	_ context.Context, _ *dynamodb.QueryInput, _ ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	if p.idx >= len(p.pages) {
		return &dynamodb.QueryOutput{}, nil
	}

	cur := p.pages[p.idx]
	p.idx++

	out := &dynamodb.QueryOutput{Count: cur.count}
	if cur.more {
		out.LastEvaluatedKey = map[string]types.AttributeValue{"k": str("next")}
	}

	return out, nil
}

func TestStore_Count_ExactLimitOnLastPage(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		pages     []struct {
			count int32
			more  bool
		}
		limit     int
		wantCount int64
		wantMore  bool
	}{
		{
			name: "count below limit",
			pages: []struct {
				count int32
				more  bool
			}{{count: 4, more: false}},
			limit: 5, wantCount: 4, wantMore: false,
		},
		{
			name: "exact limit on final page reports more false",
			pages: []struct {
				count int32
				more  bool
			}{{count: 5, more: false}},
			limit: 5, wantCount: 5, wantMore: false,
		},
		{
			name: "exact limit with remaining page reports more true",
			pages: []struct {
				count int32
				more  bool
			}{{count: 5, more: true}, {count: 2, more: false}},
			limit: 5, wantCount: 5, wantMore: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := newUnit(t)
			api := &pagedCountAPI{fakeDynamo: env.fake, pages: tt.pages}
			st, err := dynamodbstore.New(api, "segments")
			require.NoError(t, err)

			count, more, countErr := st.Count(instantCtx(t), refOf(segKeys), tt.limit)
			require.NoError(t, countErr)
			assert.Equal(t, tt.wantCount, count)
			assert.Equal(t, tt.wantMore, more)
		})
	}
}
