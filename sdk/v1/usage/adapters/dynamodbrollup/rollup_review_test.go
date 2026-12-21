package dynamodbrollup_test

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbrollup"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/ddbglobal"
)

// codeValidation is the code of an answer that is about the request, not the run.
const codeValidation = "ValidationException"

// answer is an error of the service with a code, as the SDK reports one.
type answer struct{ code string }

// refusing is a client whose first BatchWriteItem answers with the code (the later ones go through), and which records
// the deadline of every call.
type refusing struct {
	*ddbglobal.Client

	code      string
	deadlines []bool
	writes    int
	mu        sync.Mutex
}

func (a answer) Error() string { return "answer " + a.code }

func (a answer) ErrorCode() string { return a.code }

func (r *refusing) Query(
	ctx context.Context, input *dynamodb.QueryInput, opts ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	r.note(ctx)

	out, err := r.Client.Query(ctx, input, opts...)
	if err != nil {
		return out, fmt.Errorf("query: %w", err)
	}

	return out, nil
}

func (r *refusing) BatchWriteItem(
	ctx context.Context, input *dynamodb.BatchWriteItemInput, opts ...func(*dynamodb.Options),
) (*dynamodb.BatchWriteItemOutput, error) {
	r.note(ctx)

	r.mu.Lock()
	r.writes++
	first := r.writes == 1
	r.mu.Unlock()

	if first && r.code != "" {
		return nil, answer{code: r.code}
	}

	out, err := r.Client.BatchWriteItem(ctx, input, opts...)
	if err != nil {
		return out, fmt.Errorf("batch write item: %w", err)
	}

	return out, nil
}

func (r *refusing) note(ctx context.Context) {
	_, bounded := ctx.Deadline()

	r.mu.Lock()
	defer r.mu.Unlock()

	r.deadlines = append(r.deadlines, bounded)
}

// A call that is already cancelled does not walk a window of buckets that are all too young.
func TestRoller_RollUp_CancelledContext(t *testing.T) {
	t.Parallel()

	w := newRollWorld()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := w.roller(t, w.client).RollUp(ctx, &store.RollUpOptions{
		From: rollHour(), Until: rollEnd().Add(24 * time.Hour), FlagSets: []string{rollSet},
		Kinds: []store.Granularity{store.Hour},
	})
	require.ErrorIs(t, err, context.Canceled)
}

// WithRequestTimeout gives every call of the roller a deadline of its own; without it the calls take the context of the
// caller as it is.
func TestNew_RequestTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		opts []dynamodbrollup.Option
		want bool
	}{
		{
			name: "a request timeout",
			opts: []dynamodbrollup.Option{dynamodbrollup.WithRequestTimeout(time.Minute)},
			want: true,
		},
		{name: "none", want: false},
		{name: "zero", opts: []dynamodbrollup.Option{dynamodbrollup.WithRequestTimeout(0)}, want: false},
	}

	for _, row := range tests {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			w := newRollWorld()
			w.packed(t, store.Hour, "w1", map[string]int64{rollFlag: 3})
			w.advanceTo(dynamoschema.FirstPassAt(rollEnd()).Add(time.Minute))

			client := &refusing{Client: w.client}
			opts := append(
				[]dynamodbrollup.Option{dynamodbrollup.WithNow(w.table.Now), dynamodbrollup.WithTable(rollTable)},
				row.opts...)

			roller, err := dynamodbrollup.New(client, opts...)
			require.NoError(t, err)

			_, err = roller.RollUp(t.Context(), w.window())
			require.NoError(t, err)
			require.NotEmpty(t, client.deadlines)

			for _, bounded := range client.deadlines {
				assert.Equal(t, row.want, bounded)
			}
		})
	}
}

// A bucket whose write the service refuses as invalid does not stop the next bucket; any other answer does.
func TestRoller_RollUp_ItemFailureLeavesTheNextBucket(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		code       string
		wantFolded int
		wantWrites int
		wantShards bool
	}{
		{name: "an invalid request", code: codeValidation, wantFolded: 1, wantWrites: 2, wantShards: true},
		{name: "access denied stops the run", code: "AccessDeniedException", wantFolded: 0, wantWrites: 1},
	}

	for _, row := range tests {
		t.Run(row.name, func(t *testing.T) {
			t.Parallel()

			w := newRollWorld()
			w.packed(t, store.Hour, "w1", map[string]int64{rollFlag: 3})
			// the hour before has counts too
			w.put(t, map[string]types.AttributeValue{
				dynamoschema.AttrPK: sattr(
					dynamoschema.HourPK(rollSet, rollHour().Add(-time.Hour), dynamoschema.Shard(rollFlag)),
				),
				dynamoschema.AttrSK: sattr("w1"),
				dynamoschema.AttrCounts: &types.AttributeValueMemberM{
					Value: map[string]types.AttributeValue{rollFlag: nattr(2)},
				},
				dynamoschema.AttrVersion: nattr(1),
				dynamoschema.AttrExp:     nattr(rollEnd().Add(1000 * time.Hour).Unix()),
			})
			w.advanceTo(dynamoschema.FirstPassAt(rollEnd()).Add(time.Minute))

			client := &refusing{Client: w.client, code: row.code}
			opts := w.window()
			opts.From = rollHour().Add(-time.Hour)

			report, err := w.roller(t, client).RollUp(t.Context(), opts)
			require.ErrorIs(t, err, store.ErrReplied)

			code, _ := store.ReplyCode(err)
			assert.Equal(t, row.code, code)
			assert.Equal(t, row.wantFolded, report.BucketsFolded)
			assert.Equal(t, row.wantShards, report.ShardsFolded > 0, "the failed write counts no shard as folded")
			assert.GreaterOrEqual(t, report.Writes, row.wantWrites, "the failed call is a call")
		})
	}
}

// A forced fold long after the bucket plans a later expiry than the aggregate has: the aggregate is rewritten with it,
// also when its counts did not change, so that it does not expire while the marker says the bucket is kept.
func TestRoller_RollUp_ForcedFoldExtendsTheExpiryOfAnUnchangedShard(t *testing.T) {
	t.Parallel()

	w := newRollWorld()
	w.packedWith(t, "w1", map[string]int64{rollFlag: 3}, rollEnd().Add(2*time.Hour))
	w.advanceTo(dynamoschema.FirstPassAt(rollEnd()).Add(time.Minute))

	roller := w.roller(t, w.client)
	_, err := roller.RollUp(t.Context(), w.window())
	require.NoError(t, err)

	expiry := func() int64 {
		for _, held := range w.table.Items(rollRegn) {
			//nolint:errcheck // optional type assertion in test fake or helper
			sortKey, _ := held[dynamoschema.AttrSK].(*types.AttributeValueMemberS)
			if sortKey == nil {
				continue
			}

			shard, _, isShard := dynamoschema.ParseAggShardSK(sortKey.Value)
			if isShard && shard == dynamoschema.Shard(rollFlag) {
				//nolint:errcheck // optional type assertion in test fake or helper
				exp, _ := held[dynamoschema.AttrExp].(*types.AttributeValueMemberN)
				n, convErr := strconv.ParseInt(exp.Value, 10, 64)
				require.NoError(t, convErr)

				return n
			}
		}

		return 0
	}

	first := expiry()
	require.Positive(t, first)

	w.advanceTo(rollEnd().Add(70 * time.Hour))

	opts := w.window()
	opts.Force = true

	_, err = roller.RollUp(t.Context(), opts)
	require.NoError(t, err)
	assert.GreaterOrEqual(t, expiry(), w.table.Now().Add(24*time.Hour).Unix(), "kept a day past the fold")
	assert.Greater(t, expiry(), first)
	assert.Equal(t, int64(3), w.counts(t, rollFlag)[rollFlag], "the count is still there with the packed item gone")
}
