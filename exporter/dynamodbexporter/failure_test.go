package dynamodbexporter_test

import (
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// counted is the total that the table would hold of an item: the largest total that a call of it set (a call whose
// condition fails does not lower it).
func (f *fake) counted(key, flag string) int {
	f.mu.Lock()
	defer f.mu.Unlock()

	total := 0

	for _, input := range f.calls {
		if callKey(input) != key {
			continue
		}

		totals, ok := input.ExpressionAttributeValues[":c"].(*types.AttributeValueMemberM)
		if !ok {
			continue
		}

		n, ok := totals.Value[flag].(*types.AttributeValueMemberN)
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

// An item that the service APPLIED but whose answer was lost stays dirty: the next flush sets the same absolute total
// again (plus what was counted meanwhile), so the item is counted once. Export returns nil: the batch is counted.
func TestExporter_Export_AnswerLostCountsOnce(t *testing.T) {
	t.Parallel()

	client := &fake{answer: func(key string, attempt int) error {
		if key == hourKey("a", "f1") && attempt == 1 {
			return errRefused
		}

		return nil
	}}
	exp := newExporter(t, client)

	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f1", 5, now())}))
	assert.Equal(t, 1, exp.Stats().Dirty, "the hour of f1 stays dirty")
	assert.Equal(t, 1, exp.Stats().Failed)

	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f1", 2, now())}))
	assert.Equal(t, 7, client.counted(hourKey("a", "f1"), "f1"), "5 sent and applied, then set to 7 in one write: counted once")
	assert.Equal(t, 2, client.tried(hourKey("a", "f1")))
	assert.Equal(t, 7, client.counted(dayKey("a", "f1"), "f1"))
	assert.Zero(t, exp.Stats().Dirty)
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

	err := newExporter(t, client).Export(t.Context(), events)

	require.NoError(t, err)
	assert.Less(t, client.seen()*2, 60*3, "far fewer calls than items")
}

// How each kind of answer for ONE item is settled: the answers that never change are dropped, the others leave the key
// dirty (logged, tried again by the next flush), and the flush returns nil.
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
			wantFail: true, wantFailing: 2, wantOthers: 2,
		},
		{
			name: "UnrecognizedClientException is a fault of the configuration: the flush fails",
			code: "UnrecognizedClientException", wantCode: "UnrecognizedClientException",
			wantFail: true, wantFailing: 2, wantOthers: 2,
		},
		{
			name: "an unknown code is retried once and fails the flush",
			code: "SomethingNewException", wantCode: "SomethingNewException",
			wantFail: true, wantFailing: 2, wantOthers: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := &fake{answer: func(key string, _ int) error {
				if key == hourKey("a", "f2") {
					return api(tt.code)
				}

				return nil
			}}
			logger, logs := slogutil.NewObserver(-8)
			ctx := logctx.With(t.Context(), logger)
			exp := newExporter(t, client)

			for range 2 {
				require.NoError(t, exp.Export(ctx, events))
			}

			// two flushes: each item is sent once in each
			if tt.wantFail {
				failures := logs.FilterMessageSnippet("could not write some counts")
				require.Equal(t, 2, failures.Len())
				assert.Contains(t, fmt.Sprint(failures.All()[0].ContextMap()), tt.wantCode)
				assert.Equal(t, 1, exp.Stats().Dirty)
			}

			assert.Equal(t, tt.wantFailing, client.tried(hourKey("a", "f2")))
			assert.Equal(t, tt.wantOthers, client.tried(hourKey("a", "f1")))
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
		if key != hourKey("a", "f2") {
			return nil
		}

		if refusing {
			return api("ValidationException")
		}

		return api("ThrottlingException")
	}}
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	exp := newExporter(t, client)
	events := []exporter.ExportableEvent{usageEvent("a", "f1", 1, now()), usageEvent("a", "f2", 1, now())}

	require.NoError(t, exp.Export(ctx, events))

	refusing = false

	require.NoError(t, exp.Export(ctx, events))

	refusing = true

	require.NoError(t, exp.Export(ctx, events))

	assert.Equal(t, 1, logs.FilterMessageSnippet("drops counts").Len())
	assert.Zero(t, logs.FilterMessageSnippet("drops no counts again").Len())

	for _, entry := range logs.All() {
		assert.NotContains(t, entry.Message, "secret")
	}
}

// A counter write that the condition refuses is a success: a larger total of this writer is stored already. It is
// written once, not repeated, and the key is clean.
func TestExporter_Export_RefusalIsSuccess(t *testing.T) {
	t.Parallel()

	client := &fake{answer: func(key string, _ int) error {
		if strings.HasPrefix(key, "u3#h#") {
			return &types.ConditionalCheckFailedException{Item: map[string]types.AttributeValue{
				"n": &types.AttributeValueMemberN{Value: "9"},
			}}
		}

		return nil
	}}
	exp := newExporter(t, client)

	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f", 1, now())}))
	assert.Equal(t, 1, client.tried(hourKey("a", "f")))
	assert.Zero(t, exp.Stats().Dirty)
	assert.Zero(t, exp.Stats().Failed)
}
