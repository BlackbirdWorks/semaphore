package dynamodbexporter_test

import (
	"strconv"
	"testing"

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
	hourKeyF1 = "u1#h#2099-06-15T12#a | f1"
	hourKeyF2 = "u1#h#2099-06-15T12#a | f2"
)

// counted is the sum of the counts that the calls of one item added: what the table would hold of it.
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
			total += value
		}
	}

	return total
}

// An item that the service APPLIED but whose answer was lost is sent again by the flush, which then succeeds: the item
// is counted twice. This pins the documented at-least-once behaviour (the fake records a call as applied before it
// answers), so that it does not change by accident.
func TestExporter_Export_AnswerLostCountsTwice(t *testing.T) {
	t.Parallel()

	client := &fake{answer: func(key string, attempt int) error {
		if key == hourKeyF1 && attempt == 1 {
			return errRefused
		}

		return nil
	}}

	err := newExporter(client).Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f1", 5, now())})

	require.NoError(t, err)
	assert.Equal(t, 10, client.counted(hourKeyF1), "5 sent, applied twice")
	assert.Equal(t, 5, client.counted("u1#d#2099-06-15#a | f1"), "an item with no lost answer is counted once")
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
