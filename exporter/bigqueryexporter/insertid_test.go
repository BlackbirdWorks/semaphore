package bigqueryexporter_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/bigqueryexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// sameSecond is an evaluation of a flag by a user, as the next one of the same flag and user in the same second.
func sameSecond(key, user string) *exporter.FeatureEvent {
	event := featureWith("v")
	event.Key, event.UserKey, event.CreationDate = key, user, 1617970547

	return event
}

// An id is never longer than the 128 characters BigQuery takes, whatever the key. The same batch exported again by the
// same exporter (a retry after a failure) has the same ids, so BigQuery can drop the rows it took. Two events that
// look alike in ONE batch have different ids; in two different batches they have the same id (an event has no finer
// time than the second, and the exporter gets no offset), so BigQuery may drop the second.
func TestExporter_Export_FeatureInsertID(t *testing.T) {
	t.Parallel()

	long := strings.Repeat("k", 2000)

	tests := []struct {
		name string
		// first and second are the batches exported one after the other
		first      []exporter.ExportableEvent
		second     []exporter.ExportableEvent
		wantRows   int
		wantUnique int
	}{
		{
			name:       "same batch exported twice has the same ids",
			first:      []exporter.ExportableEvent{sameSecond("f", "u"), sameSecond("f", "u"), sameSecond("g", "u")},
			second:     []exporter.ExportableEvent{sameSecond("f", "u"), sameSecond("f", "u"), sameSecond("g", "u")},
			wantRows:   6,
			wantUnique: 3,
		},
		{
			name:       "same flag and user twice in a batch",
			first:      []exporter.ExportableEvent{sameSecond("f", "u"), sameSecond("f", "u")},
			wantRows:   2,
			wantUnique: 2,
		},
		{
			name:       "two batches with different events",
			first:      []exporter.ExportableEvent{sameSecond("f", "u")},
			second:     []exporter.ExportableEvent{sameSecond("g", "u"), sameSecond("f", "v")},
			wantRows:   3,
			wantUnique: 3,
		},
		{
			name:       "same key, user and second in two batches share an id",
			first:      []exporter.ExportableEvent{sameSecond("f", "u")},
			second:     []exporter.ExportableEvent{sameSecond("f", "u")},
			wantRows:   2,
			wantUnique: 1,
		},
		{
			name: "long keys",
			first: []exporter.ExportableEvent{
				sameSecond(long, long), sameSecond(long, long), sameSecond("f", long),
			},
			wantRows:   3,
			wantUnique: 3,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFakeBigQuery(t, statuses{dataset: http.StatusOK, table: http.StatusOK, insert: http.StatusOK})
			exp := &bigqueryexporter.Exporter{
				ProjectID: fakeProject, DatasetID: fixtures.FakeDataset, TableName: featureTable,
				ClientOptions: []option.ClientOption{option.WithEndpoint(fake.url), option.WithoutAuthentication()},
			}
			ctx := logctx.With(context.Background(), slog.New(slog.DiscardHandler))

			require.NoError(t, exp.Export(ctx, tt.first))

			if tt.second != nil {
				require.NoError(t, exp.Export(ctx, tt.second))
			}

			require.NoError(t, exp.Close())

			ids := map[string]struct{}{}
			rows := 0

			for _, batch := range fake.rows(t, insertFeature) {
				for _, row := range batch {
					rows++

					assert.Len(t, row.InsertID, 64)
					ids[row.InsertID] = struct{}{}
				}
			}

			assert.Equal(t, tt.wantRows, rows)
			assert.Len(t, ids, tt.wantUnique)
		})
	}
}

// Close does not wait for the call to BigQuery of a flush, and a flush that Close meets in the middle ends without a
// panic. The first call to BigQuery (the dataset of the table) is held until Close has returned, and another flush
// is not stopped by it either.
func TestExporter_Export_CloseDuringTheCallToBigQuery(t *testing.T) {
	t.Parallel()

	const wait = 10 * time.Second

	var (
		firstSeen   = make(chan struct{})
		closed      = make(chan struct{})
		secondSeen  = make(chan struct{})
		datasetOnce sync.Once
		tablesSeen  atomic.Int64
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		if strings.HasSuffix(r.URL.Path, "/datasets") {
			first := false

			datasetOnce.Do(func() { first = true })

			if first {
				close(firstSeen)
				// the flush stays in this call until Close has returned
				select {
				case <-closed:
				case <-time.After(wait):
				}
			} else {
				close(secondSeen)
			}
		}

		tablesSeen.Add(1)

		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte("{}"))
	}))
	t.Cleanup(srv.Close)

	exp := &bigqueryexporter.Exporter{
		ProjectID: fakeProject, DatasetID: fixtures.FakeDataset, TableName: featureTable, AutoMigrate: true,
		ClientOptions: []option.ClientOption{option.WithEndpoint(srv.URL), option.WithoutAuthentication()},
	}
	ctx := logctx.With(context.Background(), slog.New(slog.DiscardHandler))

	flushed := make(chan error, 1)

	go func() { flushed <- exp.Export(ctx, []exporter.ExportableEvent{sameSecond("f", "u")}) }()

	<-firstSeen

	// another flush reaches BigQuery while the first one is still in its call
	other := make(chan error, 1)

	go func() { other <- exp.Export(ctx, []exporter.ExportableEvent{sameSecond("g", "u")}) }()

	select {
	case <-secondSeen:
	case <-time.After(wait):
		assert.Fail(t, "a second flush did not reach BigQuery while the first one was in its call")
	}

	require.NoError(t, exp.Close())
	close(closed)

	// the flushes end, with an error or not, but they do not panic
	assert.Len(t, []error{<-flushed, <-other}, 2)

	require.ErrorIs(t, exp.Export(ctx, []exporter.ExportableEvent{sameSecond("f", "u")}), bigqueryexporter.ErrClosed)
}

// The client is built by the first flush and used by the next ones: a context that is cancelled after the first
// flush does not stop the second, which has a context of its own.
func TestExporter_Export_ClientOutlivesTheFirstFlush(t *testing.T) {
	t.Parallel()

	fake := newFakeBigQuery(t, statuses{dataset: http.StatusOK, table: http.StatusOK, insert: http.StatusOK})
	exp := &bigqueryexporter.Exporter{
		ProjectID: fakeProject, DatasetID: fixtures.FakeDataset, TableName: featureTable,
		ClientOptions: []option.ClientOption{option.WithEndpoint(fake.url), option.WithoutAuthentication()},
	}

	first, cancel := context.WithCancel(logctx.With(context.Background(), slog.New(slog.DiscardHandler)))

	require.NoError(t, exp.Export(first, []exporter.ExportableEvent{sameSecond("f", "u")}))
	cancel()

	second := logctx.With(context.Background(), slog.New(slog.DiscardHandler))

	require.NoError(t, exp.Export(second, []exporter.ExportableEvent{sameSecond("g", "u")}))
	require.NoError(t, exp.Close())

	assert.Len(t, fake.rows(t, insertFeature), 2)
}
