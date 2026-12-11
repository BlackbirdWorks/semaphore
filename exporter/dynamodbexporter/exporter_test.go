package dynamodbexporter_test

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/dynamodbexporter"
	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

//go:embed testdata/fixtures
var fixturesFS embed.FS

var errRefused = errors.New("dial tcp 10.9.8.7:8000: connect: refused secret-host")

// hostile is the text of an answer of the service that quotes things that must never reach an error or a log.
const hostile = "arn:aws:dynamodb:eu-west-1:123456789012:table/secret-table at https://10.9.8.7:8000 key secret-flag"

// api is an answer of the service with that code and a hostile message.
func api(code string) error {
	return &smithy.OperationError{
		ServiceID: "DynamoDB", OperationName: "UpdateItem", Err: &smithy.GenericAPIError{Code: code, Message: hostile},
	}
}

// unreadableTime is a usage record whose last use is no instant.
func unreadableTime() *exporter.UsageEvent {
	record := usageEvent("a", "f", 1, now())
	record.LastUsed = "yesterday"

	return record
}

func TestExporter_Export_Operations(t *testing.T) {
	t.Parallel()

	last := now().Add(-30 * time.Second)

	tests := []struct {
		mutate   func(*dynamodbexporter.Exporter)
		name     string
		wantFile string
		events   []exporter.ExportableEvent
	}{
		{
			name: "both bucket kinds and the last use, sets with separators, keys with unusual characters",
			events: []exporter.ExportableEvent{
				usageEvent("b#1", "g", 1, last), usageEvent("a%x", "f2.x", 2, last), usageEvent("a%x", "$f1", 3, last),
				usageEvent("a%x", "$f1", 4, last.Add(-time.Second)),
			},
			wantFile: "export_both.txt",
		},
		{
			name:     "hourly buckets off",
			mutate:   func(e *dynamodbexporter.Exporter) { e.HourlyRetention = 0 },
			events:   []exporter.ExportableEvent{usageEvent("a", "f", 1, last)},
			wantFile: "export_daily_only.txt",
		},
		{
			name: "a last use retention of zero removes exp, and the default table is used",
			mutate: func(e *dynamodbexporter.Exporter) {
				e.LastUsedRetention = 0
				e.Table = ""
			},
			events:   []exporter.ExportableEvent{usageEvent("a", "f", 1, last)},
			wantFile: "export_never_expires.txt",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := &fake{}
			exp := newExporter(client)

			if tt.mutate != nil {
				tt.mutate(exp)
			}

			require.NoError(t, exp.Export(t.Context(), tt.events))
			assert.Positive(t, client.seen(), "the flush made calls")
			assert.False(t, client.unbounded.Load(), "the calls are bounded by the timeout")
			fixture.Assert(t, fixturesFS, tt.wantFile, client.render())
		})
	}
}

func TestExporter_Export_NothingToWrite(t *testing.T) {
	t.Parallel()

	client := &fake{}
	exp := newExporter(client)

	require.NoError(t, exp.Export(t.Context(), nil))
	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f", 0, now())}))
	assert.Zero(t, client.seen())
	assert.True(t, exp.IsBulk())
}

func TestExporter_Export_Refuses(t *testing.T) {
	t.Parallel()

	events := []exporter.ExportableEvent{usageEvent("a", "f", 1, now())}

	tests := []struct {
		mutate  func(*dynamodbexporter.Exporter)
		wantErr error
		name    string
		events  []exporter.ExportableEvent
	}{
		{
			name: "a table name that DynamoDB refuses", events: events, wantErr: dynamodbexporter.ErrInvalidTable,
			mutate: func(e *dynamodbexporter.Exporter) { e.Table = "no" },
		},
		{
			name: "no client", events: events, wantErr: dynamodbexporter.ErrNoClient,
			mutate: func(e *dynamodbexporter.Exporter) { e.Client = nil },
		},
		{
			name: "an event that is no usage record", wantErr: usagefold.ErrUnsupportedEvent,
			events: []exporter.ExportableEvent{new(exporter.FeatureEvent)},
		},
		{
			name: "a record with an unreadable time", wantErr: usagefold.ErrBadRecord,
			events: []exporter.ExportableEvent{unreadableTime()},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := &fake{}
			exp := newExporter(client)

			if tt.mutate != nil {
				tt.mutate(exp)
			}

			require.ErrorIs(t, exp.Export(t.Context(), tt.events), tt.wantErr)
			assert.Zero(t, client.seen())
		})
	}
}

func TestCheckTable(t *testing.T) {
	t.Parallel()

	require.NoError(t, dynamodbexporter.CheckTable(""))
	require.NoError(t, dynamodbexporter.CheckTable("a.b-c_9"))
	require.ErrorIs(t, dynamodbexporter.CheckTable("a b"), dynamodbexporter.ErrInvalidTable)
	require.ErrorIs(t, dynamodbexporter.CheckTable(strings.Repeat("t", 256)), dynamodbexporter.ErrInvalidTable)
}

// The fan out is wide and bounded, observed as relations. The fake holds each call until 8 are in flight at once, so a
// fan out narrower than 8 would stop at the timeout of the flush and fail the test; and when no call is ever released,
// the calls in flight at the end are far fewer than the items: the fan out is not one goroutine for each item.
func TestExporter_Export_FanOutBound(t *testing.T) {
	t.Parallel()

	events := make([]exporter.ExportableEvent, 0, 40)

	for i := range 40 {
		events = append(events, usageEvent("a", "flag"+strconv.Itoa(i), 1, now()))
	}

	t.Run("at least 8 calls in flight at once", func(t *testing.T) {
		t.Parallel()

		client := withBarrier(8)
		exp := newExporter(client)
		exp.Timeout = time.Minute

		require.NoError(t, exp.Export(t.Context(), events))
		assert.Equal(t, 40*3, client.seen(), "a last use, an hourly and a daily bucket for each flag, once each")
	})

	t.Run("far fewer calls in flight than items", func(t *testing.T) {
		t.Parallel()

		client := withBarrier(1000) // never reached: every call that is sent waits for the end of the flush
		exp := newExporter(client)
		exp.Timeout = 100 * time.Millisecond

		require.NoError(t, exp.Export(t.Context(), events))
		assert.Less(t, int(client.peak.Load())*2, 40*3)
	})
}

func TestExporter_Export_Partial(t *testing.T) {
	t.Parallel()

	events := []exporter.ExportableEvent{
		usageEvent("a", "f1", 1, now()), usageEvent("a", "f2", 1, now()), usageEvent("a", "f3", 1, now()),
	}

	const failing = "u1#last#a | f2"

	tests := []struct {
		answer       func(key string, attempt int) error
		name         string
		wantInLog    string
		wantNotInLog string
		wantFailing  int
		wantFailed   int
	}{
		{
			name: "an item that fails once is sent again by the next flush, the others once",
			answer: func(key string, attempt int) error {
				if key == failing && attempt == 1 {
					return api("ProvisionedThroughputExceededException")
				}

				return nil
			},
			wantFailing: 2, wantFailed: 1, wantInLog: "ProvisionedThroughputExceededException",
		},
		{
			name: "an item that keeps failing stays dirty and is sent once in each flush",
			answer: func(key string, _ int) error {
				if key == failing {
					return api("ProvisionedThroughputExceededException")
				}

				return nil
			},
			wantFailing: 2, wantFailed: 2, wantInLog: store.ErrReplied.Error(), wantNotInLog: "secret",
		},
		{
			name: "a network error is unavailable",
			answer: func(key string, _ int) error {
				if key == failing {
					return errRefused
				}

				return nil
			},
			wantFailing: 2, wantFailed: 2, wantInLog: store.ErrUnavailable.Error(), wantNotInLog: "10.9.8.7",
		},
		{
			name: "an answer with a code that is no token is unexpected",
			answer: func(key string, _ int) error {
				if key == failing {
					return api("not a token: secret-flag")
				}

				return nil
			},
			wantFailing: 2, wantFailed: 2, wantInLog: store.ErrUnexpectedReply.Error(), wantNotInLog: "secret",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := &fake{answer: tt.answer}
			logger, logs := slogutil.NewObserver(-8)
			ctx := logctx.With(t.Context(), logger)
			exp := newExporter(client)

			require.NoError(t, exp.Export(ctx, events))
			require.NoError(t, exp.Export(ctx, events))

			assert.Equal(t, tt.wantFailing, client.tried(failing))
			assert.Equal(t, tt.wantFailed, exp.Stats().Failed)
			// the last use of the others is written once: the second flush is inside the interval

			assert.Equal(t, 1, client.tried("u1#last#a | f1"))
			assert.Equal(t, 1, client.tried("u1#last#a | f3"))

			for _, entry := range logs.FilterMessageSnippet("could not write some counts").All() {
				assert.Contains(t, fmt.Sprint(entry.ContextMap()), tt.wantInLog)

				if tt.wantNotInLog != "" {
					assert.NotContains(t, fmt.Sprint(entry.ContextMap()), tt.wantNotInLog)
				}
			}
		})
	}
}

func TestExporter_Export_ErrorCode(t *testing.T) {
	t.Parallel()

	client := &fake{answer: func(string, int) error { return api("ProvisionedThroughputExceededException") }}
	logger, logs := slogutil.NewObserver(-8)
	exp := newExporter(client)

	require.NoError(
		t,
		exp.Export(logctx.With(t.Context(), logger), []exporter.ExportableEvent{usageEvent("a", "f", 1, now())}),
	)

	lines := logs.FilterMessageSnippet("could not write some counts")
	require.Equal(t, 1, lines.Len())
	assert.Contains(t, fmt.Sprint(lines.All()[0].ContextMap()), "ProvisionedThroughputExceededException")
	assert.Equal(t, 3, exp.Stats().Failed)
	assert.Equal(t, 2, exp.Stats().Dirty, "the hour and the day")
}

func TestExporter_Export_ConditionFailedIsNoError(t *testing.T) {
	t.Parallel()

	client := &fake{answer: func(key string, _ int) error {
		if strings.HasPrefix(key, "u1#last#") {
			return &types.ConditionalCheckFailedException{Message: &[]string{hostile}[0]}
		}

		return nil
	}}

	require.NoError(
		t,
		newExporter(client).Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f", 1, now())}),
	)
	assert.Equal(t, 3, client.seen(), "a failed condition is the answer of a newer stored use, and is not repeated")
}

func TestExporter_Export_Drops(t *testing.T) {
	t.Parallel()

	events := []exporter.ExportableEvent{usageEvent("a", "f1", 1, now()), usageEvent("a", "f2", 1, now())}

	t.Run("some refused for good: dropped, counted and logged once, the rest succeeds", func(t *testing.T) {
		t.Parallel()

		client := &fake{answer: func(key string, _ int) error {
			if strings.HasSuffix(key, "| f2#<writer>/00000000") && strings.HasPrefix(key, "u2#h#") {
				return api("ValidationException")
			}

			return nil
		}}
		logger, logs := slogutil.NewObserver(-8)
		ctx := logctx.With(t.Context(), logger)
		exp := newExporter(client)

		require.NoError(t, exp.Export(ctx, events))
		require.NoError(t, exp.Export(ctx, events), "the same drop logs nothing more")
		assert.Equal(
			t,
			1,
			client.tried("u2#h#2099-06-15T12#a | f2#<writer>/00000000")/2,
			"refused for good: sent once each flush",
		)

		lines := logs.FilterMessageSnippet("drops counts")
		require.Equal(t, 1, lines.Len())

		for _, entry := range logs.All() {
			assert.NotContains(t, fmt.Sprint(entry.Message, entry.ContextMap()), "secret")
		}

		assert.Equal(t, "ValidationException", lines.All()[0].ContextMap()["code"])
	})

	t.Run("every item refused for good fails the flush with the code", func(t *testing.T) {
		t.Parallel()

		client := &fake{answer: func(string, int) error { return api("ValidationException") }}
		err := newExporter(client).Export(t.Context(), events)

		require.ErrorIs(t, err, store.ErrReplied)
		assert.NotContains(t, err.Error(), "secret")
		assert.Equal(t, 6, client.seen(), "refused for good: never sent again")
	})

	t.Run("the log says when it ends", func(t *testing.T) {
		t.Parallel()

		refuse := true
		client := &fake{}
		client.answer = func(key string, _ int) error {
			if refuse && key == "u2#d#2099-06-15#a | f2#<writer>/00000000" {
				return api("ValidationException")
			}

			return nil
		}
		logger, logs := slogutil.NewObserver(-8)
		ctx := logctx.With(t.Context(), logger)
		exp := newExporter(client)

		require.NoError(t, exp.Export(ctx, events))

		refuse = false

		require.NoError(t, exp.Export(ctx, events))
		assert.Equal(t, 1, logs.FilterMessageSnippet("drops no counts again").Len())
	})
}

func TestExporter_Export_MissingTable(t *testing.T) {
	t.Parallel()

	missing := true
	client := &fake{answer: func(string, int) error {
		if missing {
			return &types.ResourceNotFoundException{Message: &[]string{hostile}[0]}
		}

		return nil
	}}
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)
	exp := newExporter(client)
	events := []exporter.ExportableEvent{usageEvent("a", "f", 1, now())}

	for range 2 {
		require.NoError(t, exp.Export(ctx, events), "the batch is counted: the manager must not send it again")
		assert.Positive(t, exp.Stats().Dirty)
	}

	assert.Equal(t, 1, logs.FilterMessageSnippet("finds no table to write to").Len(), "logged when it starts")

	missing = false

	require.NoError(t, exp.Export(ctx, events))
	assert.Equal(t, 1, logs.FilterMessageSnippet("finds its table again").Len())
	assert.Zero(t, exp.Stats().Dirty, "every total is written, with all that was counted meanwhile")

	for _, entry := range logs.All() {
		assert.NotContains(t, entry.Message+fmt.Sprint(entry.ContextMap()), "secret")
	}
}

// flushBound is the timeout of a flush that is meant to end by its deadline.
const flushBound = 50 * time.Millisecond

func TestExporter_Export_Context(t *testing.T) {
	t.Parallel()

	events := []exporter.ExportableEvent{usageEvent("a", "f", 1, now())}

	t.Run("a canceled context writes nothing and keeps the counts", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		exp := newExporter(&fake{})

		require.NoError(t, exp.Export(ctx, events))
		assert.Equal(t, 2, exp.Stats().Dirty, "nothing was written: the counts are kept")
	})

	t.Run("a deadline of the flush ends the calls and keeps the counts", func(t *testing.T) {
		t.Parallel()

		client := withBarrier(1000) // never reached: every call waits for the end of the flush
		exp := newExporter(client)
		exp.Timeout = flushBound

		require.NoError(t, exp.Export(t.Context(), events))
		assert.Equal(t, 2, exp.Stats().Dirty)
		// On a loaded runner the deadline may pass before any call starts (the exporter then sends none), so the
		// relation is: no call that was made ran without the deadline. A flush that makes calls is shown to bound them
		// in TestExporter_Export_Operations.
		assert.False(t, client.unbounded.Load(), "every call that was made carries the deadline of the flush")
	})
}

// A panic of the client is the failure of that item: the others are written, the flush returns, and the text holds
// nothing of the panic.
func TestExporter_Export_Panic(t *testing.T) {
	t.Parallel()

	client := &fake{answer: func(key string, _ int) error {
		if key == "u1#last#a | f2" {
			panic("secret-flag exploded")
		}

		return nil
	}}
	events := []exporter.ExportableEvent{usageEvent("a", "f1", 1, now()), usageEvent("a", "f2", 1, now())}

	logger, logs := slogutil.NewObserver(-8)

	require.NoError(t, newExporter(client).Export(logctx.With(t.Context(), logger), events))

	for _, entry := range logs.FilterMessageSnippet("could not write some counts").All() {
		assert.Contains(t, fmt.Sprint(entry.ContextMap()), "panicked")
		assert.NotContains(t, fmt.Sprint(entry.ContextMap()), "secret")
	}

	assert.Equal(t, 1, client.tried("u1#last#a | f1"))
	assert.Equal(t, 1, client.tried("u2#d#2099-06-15#a | f1#<writer>/00000000"))
}
