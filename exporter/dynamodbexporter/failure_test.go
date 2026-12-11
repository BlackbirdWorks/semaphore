package dynamodbexporter_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/dynamodbexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	hourKeyF1 = "u2#h#2099-06-15T12#a | f1#<writer>/00000000"
	hourKeyF2 = "u2#h#2099-06-15T12#a | f2#<writer>/00000000"
)

// counted is the total that the table would hold of an item: the largest total that a call of it set (a call whose
// condition fails does not lower it).
func (f *fake) counted(key string) int {
	f.mu.Lock()
	defer f.mu.Unlock()

	total := 0

	for _, input := range f.calls {
		if callKey(input) != key {
			continue
		}

		n, ok := input.ExpressionAttributeValues[":n"].(*types.AttributeValueMemberN)
		if !ok {
			continue
		}

		value, err := strconv.Atoi(n.Value)
		if err == nil {
			total = max(total, value)
		}
	}

	return total
}

// An item that the service APPLIED but whose answer was lost is sent again by the flush, which then succeeds: the call
// sets the same absolute total, so the item is counted once (the fake records a call as applied before it answers).
func TestExporter_Export_AnswerLostCountsOnce(t *testing.T) {
	t.Parallel()

	client := &fake{answer: func(key string, attempt int) error {
		if key == hourKeyF1 && attempt == 1 {
			return errRefused
		}

		return nil
	}}

	err := newExporter(client).Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f1", 5, now())})

	require.NoError(t, err)
	assert.Equal(t, 5, client.counted(hourKeyF1), "5 sent, applied twice, set to the same total")
	assert.Equal(t, 2, client.tried(hourKeyF1))
	assert.Equal(
		t,
		5,
		client.counted("u2#d#2099-06-15#a | f1#<writer>/00000000"),
		"an item with no lost answer is counted once",
	)
}

// A table that does not exist stops the sending: the calls that are not sent yet are not sent. The fake answers every
// call that it gets with that error, so a fan out that goes on sends every item.
func TestExporter_Export_MissingTableStopsSending(t *testing.T) {
	t.Parallel()

	events := make([]exporter.ExportableEvent, 0, 60)

	for i := range 60 {
		events = append(events, usageEvent("a", "flag"+strconv.Itoa(i), 1, now()))
	}

	client := &fake{answer: func(string, int) error { return &types.ResourceNotFoundException{} }}

	err := newExporter(client).Export(t.Context(), events)

	require.ErrorIs(t, err, dynamodbexporter.ErrMissingTable)
	assert.Less(t, client.seen()*2, 60*3, "far fewer calls than items")
}

// How each kind of answer for ONE item is settled: the answers that never change are dropped, the others fail the flush
// after one repeat, and the items that did succeed are sent again by every repeat of the failing flush (documented).
func TestExporter_Export_FailureClasses(t *testing.T) {
	t.Parallel()

	events := []exporter.ExportableEvent{usageEvent("a", "f1", 1, now()), usageEvent("a", "f2", 1, now())}

	tests := []struct {
		name         string
		code         string
		wantCode     string
		wantFailing  int
		wantOthers   int
		wantDropLogs int
		wantFail     bool
	}{
		{
			name: "ItemCollectionSizeLimitExceededException is dropped like a validation refusal",
			code: "ItemCollectionSizeLimitExceededException", wantCode: "ItemCollectionSizeLimitExceededException",
			wantFailing: 2, wantOthers: 2, wantDropLogs: 1,
		},
		{
			name: "AccessDeniedException is a fault of the configuration: the flush fails",
			code: "AccessDeniedException", wantCode: "AccessDeniedException",
			wantFail: true, wantFailing: 4, wantOthers: 2,
		},
		{
			name: "UnrecognizedClientException is a fault of the configuration: the flush fails",
			code: "UnrecognizedClientException", wantCode: "UnrecognizedClientException",
			wantFail: true, wantFailing: 4, wantOthers: 2,
		},
		{
			name: "an unknown code is retried once and fails the flush",
			code: "SomethingNewException", wantCode: "SomethingNewException",
			wantFail: true, wantFailing: 4, wantOthers: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := &fake{answer: func(key string, _ int) error {
				if key == hourKeyF2 {
					return api(tt.code)
				}

				return nil
			}}
			logger, logs := slogutil.NewObserver(-8)
			ctx := logctx.With(t.Context(), logger)
			exp := newExporter(client)

			for range 2 {
				err := exp.Export(ctx, events)

				if !tt.wantFail {
					require.NoError(t, err)

					continue
				}

				require.ErrorIs(t, err, dynamodbexporter.ErrWrite)
				require.ErrorIs(t, err, store.ErrReplied)

				code, ok := store.ReplyCode(err)
				require.True(t, ok)
				assert.Equal(t, tt.wantCode, code)
				assert.NotContains(t, err.Error(), "secret")
			}

			// two flushes: the failing item is sent once or twice in each, the others once in each
			assert.Equal(t, tt.wantFailing, client.tried(hourKeyF2))
			assert.Equal(t, tt.wantOthers, client.tried(hourKeyF1))
			assert.Equal(t, tt.wantDropLogs, logs.FilterMessageSnippet("drops counts").Len())
		})
	}
}

// A flush that fails judges no change of the drops: the drop of a flush that completed is logged once, and a failed
// flush in between neither says "no drops again" nor makes the next drop log again.
func TestExporter_Export_DropLogIgnoresFailedFlush(t *testing.T) {
	t.Parallel()

	refusing := true
	client := &fake{answer: func(key string, _ int) error {
		if key != hourKeyF2 {
			return nil
		}

		if refusing {
			return api("ValidationException")
		}

		return api("ThrottlingException")
	}}
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	exp := newExporter(client)
	events := []exporter.ExportableEvent{usageEvent("a", "f1", 1, now()), usageEvent("a", "f2", 1, now())}

	require.NoError(t, exp.Export(ctx, events))

	refusing = false

	require.Error(t, exp.Export(ctx, events))

	refusing = true

	require.NoError(t, exp.Export(ctx, events))

	assert.Equal(t, 1, logs.FilterMessageSnippet("drops counts").Len())
	assert.Zero(t, logs.FilterMessageSnippet("drops no counts again").Len())

	for _, entry := range logs.All() {
		assert.NotContains(t, entry.Message, "secret")
	}
}

// A counter write that is refused with a stored total the writer did not count is written again on top of it, once;
// a refusal that carries no total is final.
func TestExporter_Export_StoredTotalNotCounted(t *testing.T) {
	t.Parallel()

	tests := []struct {
		item map[string]types.AttributeValue
		name string
		// wantCalls is the number of calls for the hour counter, wantN the :n of the last one
		wantN     string
		wantCalls int
	}{
		{
			name:      "a stored total",
			item:      map[string]types.AttributeValue{"n": &types.AttributeValueMemberN{Value: "9"}},
			wantCalls: 2, wantN: "10",
		},
		{name: "no total in the refusal", wantCalls: 1, wantN: "1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := &fake{answer: func(key string, attempt int) error {
				if attempt == 1 && strings.HasPrefix(key, "u2#h#") {
					return &types.ConditionalCheckFailedException{Item: tt.item}
				}

				return nil
			}}

			err := newExporter(client).Export(t.Context(), []exporter.ExportableEvent{
				usageEvent("a", "f", 1, now()),
			})
			require.NoError(t, err)

			var hourly []*dynamodb.UpdateItemInput

			for _, call := range client.calls {
				if strings.HasPrefix(attr(call.Key["pk"]), "u2#h#") {
					hourly = append(hourly, call)
				}
			}

			require.Len(t, hourly, tt.wantCalls)
			assert.Equal(t, tt.wantN, attr(hourly[len(hourly)-1].ExpressionAttributeValues[":n"]))
		})
	}
}
