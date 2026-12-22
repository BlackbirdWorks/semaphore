package bigqueryexporter_test

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"text/template"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/bigqueryexporter"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// usageFlagA is the value of a test record that several rows share.
const usageFlagA = "flag-a"

// usageTenant is the value of a test record that several rows share.
const usageTenant = "tenant"

// maskedInsertID stands for the insert id of a feature or tracking row, which holds the random id of the exporter.
const maskedInsertID = "<insert-id>"

const (
	fakeProject        = "fake-project"
	datasetsPath       = "POST /projects/fake-project/datasets"
	tablesPath         = "POST /projects/fake-project/datasets/fake-dataset/tables"
	insertFeature      = "POST /projects/fake-project/datasets/fake-dataset/tables/feature-table/insertAll"
	insertTracking     = "POST /projects/fake-project/datasets/fake-dataset/tables/tracking-table/insertAll"
	insertDefaultUsage = "POST /projects/fake-project/datasets/fake-dataset/tables/flag_usage/insertAll"
	insertUsage        = "POST /projects/fake-project/datasets/fake-dataset/tables/usage-table/insertAll"
	insertDefault      = "POST /projects/fake-project/datasets/fake-dataset/tables/feature_flag_evaluations/insertAll"
	featureTable       = "feature-table"
	trackingTable      = "tracking-table"
	usageTable         = "usage-table"
	amount             = "amount"
	country            = "country"
	unsupportedFunc    = "marshal from Go func"
	// maxRowsPerInsert is the number of rows BigQuery accepts in one streaming insert, with a margin.
	maxRowsPerInsert = 10000
)

// The names of the columns that the rows of several tables share.
const (
	rowKind     = "kind"
	rowKey      = "key"
	rowCreation = "creation_date"
)

// kindString is the column of the kind, in the form the schemas of the tests have it.
const kindString = "kind:STRING"

// keyString is the column of the key of the flag or of the event, in the form the schemas of the tests have it.
const keyString = "key:STRING"

// creationDateInteger is the column of the creation date, in the form the schemas of the tests have it.
const creationDateInteger = "creation_date:INTEGER"

// sentRow is a row of an insertAll request.
type sentRow struct {
	JSON     map[string]any `json:"json"`
	InsertID string         `json:"insertId"`
}

type exportCase struct {
	wantRows      map[string][][]sentRow
	wantRowCounts map[string][]int
	name          string
	table         string
	wantErr       string
	events        []exporter.ExportableEvent
	credentials   []byte
	wantLines     []string
	wantSchemas   [][]string
	status        statuses
	autoMigrate   bool
}

// request is a call the fake endpoint received.
type request struct {
	line string
	body []byte
}

// fakeBigQuery is a BigQuery endpoint: it answers the creation of the dataset, the creation of the table and the
// insertion of rows with the status of the case, and keeps what it received.
type fakeBigQuery struct {
	url      string
	requests []request
	// insertCode, when above 0, is the status of the insertion of rows instead of the one of the case: a test sets it
	// to make the table vanish.
	insertCode int
	mu         sync.Mutex
}

type statuses struct {
	dataset, table, insert int
	// garbledTable makes the answer of the table creation a body that is not JSON.
	garbledTable bool
}

// unsupportedEvent is an exportable event this exporter does not handle.
type unsupportedEvent struct{ key string }

func newFakeBigQuery(tb testing.TB, status statuses) *fakeBigQuery {
	tb.Helper()

	fake := &fakeBigQuery{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		//nolint:errcheck // best-effort body read/copy in test fake
		body, _ := io.ReadAll(r.Body)

		fake.mu.Lock()
		fake.requests = append(fake.requests, request{line: r.Method + " " + r.URL.Path, body: body})
		fake.mu.Unlock()

		code := status.insert

		fake.mu.Lock()
		if fake.insertCode > 0 {
			code = fake.insertCode
		}
		fake.mu.Unlock()

		switch {
		case strings.HasSuffix(r.URL.Path, "/datasets"):
			code = status.dataset
		case strings.HasSuffix(r.URL.Path, "/tables"):
			code = status.table
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)

		if status.garbledTable && strings.HasSuffix(r.URL.Path, "/tables") {
			//nolint:errcheck // best-effort write in test handler or fake
			_, _ = w.Write([]byte("not json"))

			return
		}

		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte("{}"))
	}))
	tb.Cleanup(srv.Close)

	fake.url = srv.URL

	return fake
}

func (f *fakeBigQuery) lines() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	lines := make([]string, 0, len(f.requests))

	for _, req := range f.requests {
		lines = append(lines, req.line)
	}

	return lines
}

// rows returns the rows of each insertAll request to the path, in order.
func (f *fakeBigQuery) rows(tb testing.TB, line string) [][]sentRow {
	tb.Helper()

	f.mu.Lock()
	defer f.mu.Unlock()

	var batches [][]sentRow

	for _, req := range f.requests {
		if req.line != line {
			continue
		}

		var body struct {
			Rows []sentRow `json:"rows"`
		}

		require.NoError(tb, json.Unmarshal(req.body, &body, jsonkit.Lenient()))

		batches = append(batches, body.Rows)
	}

	return batches
}

// schemas returns the columns ("name:type") of the table of each table creation request.
func (f *fakeBigQuery) schemas(tb testing.TB) [][]string {
	tb.Helper()

	f.mu.Lock()
	defer f.mu.Unlock()

	var schemas [][]string

	for _, req := range f.requests {
		if req.line != tablesPath {
			continue
		}

		var body struct {
			Schema struct {
				Fields []struct {
					Name string `json:"name"`
					Type string `json:"type"`
				} `json:"fields"`
			} `json:"schema"`
		}

		require.NoError(tb, json.Unmarshal(req.body, &body, jsonkit.Lenient()))

		columns := make([]string, 0, len(body.Schema.Fields))
		for _, field := range body.Schema.Fields {
			columns = append(columns, field.Name+":"+field.Type)
		}

		schemas = append(schemas, columns)
	}

	return schemas
}

func (unsupportedEvent) GetUserKey() string { return "" }

func (u unsupportedEvent) GetKey() string { return u.key }

func (unsupportedEvent) GetCreationDate() int64 { return 0 }

func (unsupportedEvent) FormatInJSON() ([]byte, error) { return nil, nil }

func (unsupportedEvent) FormatInCSV(_ *template.Template) ([]byte, error) { return nil, nil }

func featureColumns() []string {
	return []string{
		kindString, "context_kind:STRING", "user_key:STRING", creationDateInteger, keyString,
		"variation:STRING", "value:JSON", "default:BOOLEAN", "version:STRING", "source:STRING", "metadata:JSON",
	}
}

func trackingColumns() []string {
	return []string{
		kindString, "context_kind:STRING", "user_key:STRING", creationDateInteger, keyString,
		"tracking_details:JSON", "evaluation_context:JSON",
	}
}

func usageColumns() []string {
	return []string{
		kindString, "flag_set:STRING", keyString, "count:INTEGER", "last_used:TIMESTAMP",
		"window_start:TIMESTAMP", "window_end:TIMESTAMP", creationDateInteger,
	}
}

// usageStart is the start of the usage window of the tests: the static instant of the package.
func usageStart() time.Time { return clocktest.Instant() }

func usageRecord() *exporter.UsageEvent {
	start := usageStart()

	return exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     usageTenant,
		Key:         usageFlagA,
		Count:       5,
		LastUsed:    start.Add(42 * time.Second),
		WindowStart: start,
		WindowEnd:   start.Add(time.Minute),
	})
}

// maskInstance replaces the insert ids of the rows, which hold the random instance id of the exporter and that a test
// can not know: TestExporter_Export_FeatureInsertID checks them.
func maskInstance(batches [][]sentRow) [][]sentRow {
	masked := make([][]sentRow, len(batches))

	for i, batch := range batches {
		masked[i] = make([]sentRow, len(batch))

		for col, row := range batch {
			if row.JSON[rowKind] == "usage" {
				row.InsertID = "<usage-id>"
			} else {
				row.InsertID = maskedInsertID
			}

			masked[i][col] = row
		}
	}

	return masked
}

func TestExporter_IsBulk(t *testing.T) {
	t.Parallel()

	e := &bigqueryexporter.Exporter{}

	assert.True(t, e.IsBulk(), "BigQuery exporter is a bulk one")
}

func manyEvents(count int) []exporter.ExportableEvent {
	events := make([]exporter.ExportableEvent, 0, count)
	for i := range count {
		events = append(events, &exporter.FeatureEvent{
			Kind: fixtures.KindFeature, UserKey: fmt.Sprintf("user-%d", i), CreationDate: int64(i),
			Key: fixtures.FlagKeyGeneric, Value: true,
			ContextKind: "",
			Variation:   "",
			Default:     false,
			Version:     "",
			Source:      "",
			Metadata:    nil,
		})
	}

	return events
}

func sizedFeature(key string, payloadBytes int) *exporter.FeatureEvent {
	return &exporter.FeatureEvent{
		Kind: fixtures.KindFeature, ContextKind: "", UserKey: "u", CreationDate: 1,
		Key: key, Variation: "v", Value: strings.Repeat("x", payloadBytes),
		Default: false, Version: "", Source: "", Metadata: nil,
	}
}

func runExportCase(t *testing.T, spec *exportCase) {
	t.Helper()

	fake := newFakeBigQuery(t, spec.status)
	exp := &bigqueryexporter.Exporter{
		ProjectID: fakeProject, DatasetID: fixtures.FakeDataset, TableName: spec.table,
		AutoMigrate: spec.autoMigrate, GoogleCredentials: spec.credentials,
		ClientOptions: []option.ClientOption{option.WithEndpoint(fake.url), option.WithoutAuthentication()},
	}

	err := exp.Export(logctx.With(context.Background(), slog.New(slog.DiscardHandler)), spec.events)
	if spec.wantErr != "" {
		require.ErrorContains(t, err, spec.wantErr)
	} else {
		require.NoError(t, err)
	}

	assert.Equal(t, spec.wantLines, append([]string(nil), fake.lines()...))

	for line, want := range spec.wantRows {
		assert.Equal(t, want, maskInstance(fake.rows(t, line)))
	}

	for line, want := range spec.wantRowCounts {
		batches := fake.rows(t, line)
		counts := make([]int, 0, len(batches))

		for _, batch := range batches {
			counts = append(counts, len(batch))
		}

		assert.Equal(t, want, counts)
	}

	if spec.wantSchemas != nil {
		assert.Equal(t, spec.wantSchemas, fake.schemas(t))
	}

	require.NoError(t, exp.Close())
}

func TestExporter_Export(t *testing.T) {
	t.Parallel()

	ok := statuses{dataset: http.StatusOK, table: http.StatusOK, insert: http.StatusOK}
	feature := &exporter.FeatureEvent{
		Kind: fixtures.KindFeature, ContextKind: fixtures.ContextKindUser, UserKey: fixtures.UserKeyUser,
		CreationDate: 1617970547, Key: fixtures.FlagKeyGeneric, Variation: fixtures.VariationA,
		Value: map[string]any{"enabled": true}, Version: "v1", Source: fixtures.SourceServer,
		Metadata: map[string]any{"provider": "go"},
		Default:  false,
	}
	tracking := &exporter.TrackingEvent{
		Kind: fixtures.KindTracking, ContextKind: fixtures.ContextKindUser, UserKey: fixtures.UserKeyUser,
		CreationDate: 1617970547, Key: fixtures.TrackingEventKey,
		TrackingDetails: map[string]any{amount: 42}, EvaluationContext: map[string]any{country: "FR"},
	}
	simpleFeature := []exporter.ExportableEvent{featureWith(true)}

	const (
		threeMiB = 3 * 1024 * 1024
		fiveMiB  = 5 * 1024 * 1024
		nineMiB  = 9 * 1024 * 1024
	)

	tests := []exportCase{
		{
			name: "a feature event", events: []exporter.ExportableEvent{feature}, table: featureTable, status: ok,
			wantLines: []string{insertFeature},
			wantRows: map[string][][]sentRow{insertFeature: {{{
				InsertID: maskedInsertID,
				JSON: map[string]any{
					"kind":          fixtures.KindFeature,
					"context_kind":  fixtures.ContextKindUser,
					"user_key":      fixtures.UserKeyUser,
					"creation_date": float64(1617970547),
					"key":           fixtures.FlagKeyGeneric,
					"variation":     fixtures.VariationA,
					"value":         `{"enabled":true}`,
					"default":       false,
					"version":       "v1",
					"source":        fixtures.SourceServer,
					"metadata":      `{"provider":"go"}`,
				},
			}}}},
		},
		{
			name: "a tracking event", events: []exporter.ExportableEvent{tracking}, table: trackingTable, status: ok,
			wantLines: []string{insertTracking},
			wantRows: map[string][][]sentRow{insertTracking: {{{
				InsertID: maskedInsertID,
				JSON: map[string]any{
					"kind":               fixtures.KindTracking,
					"context_kind":       fixtures.ContextKindUser,
					"user_key":           fixtures.UserKeyUser,
					"creation_date":      float64(1617970547),
					"key":                fixtures.TrackingEventKey,
					"tracking_details":   `{"amount":42}`,
					"evaluation_context": `{"country":"FR"}`,
				},
			}}}},
		},
		{
			name: "a mixed batch", events: []exporter.ExportableEvent{feature, tracking, feature}, table: featureTable,
			status: ok, wantErr: "mixed event types",
		},
		{
			name: "the default table name", events: simpleFeature, status: ok,
			wantLines: []string{insertDefault}, wantRowCounts: map[string][]int{insertDefault: {1}},
		},
		{
			name: "auto migrate creates the feature table", events: simpleFeature, table: featureTable, status: ok,
			autoMigrate: true, wantLines: []string{datasetsPath, tablesPath, insertFeature},
			wantSchemas: [][]string{featureColumns()}, wantRowCounts: map[string][]int{insertFeature: {1}},
		},
		{
			name: "auto migrate creates the tracking table", table: trackingTable, status: ok, autoMigrate: true,
			events:    []exporter.ExportableEvent{trackingEvent()},
			wantLines: []string{datasetsPath, tablesPath, insertTracking}, wantSchemas: [][]string{trackingColumns()},
			wantRowCounts: map[string][]int{insertTracking: {1}},
		},
		{
			name:   "auto migrate accepts a dataset and a table that exist",
			events: simpleFeature, table: featureTable, autoMigrate: true,
			status:    statuses{dataset: http.StatusConflict, table: http.StatusConflict, insert: http.StatusOK},
			wantLines: []string{datasetsPath, tablesPath, insertFeature}, wantSchemas: [][]string{featureColumns()},
			wantRowCounts: map[string][]int{insertFeature: {1}},
		},
		{
			name: "no table is created without auto migrate", events: simpleFeature, table: featureTable, status: ok,
			wantLines: []string{insertFeature}, wantRowCounts: map[string][]int{insertFeature: {1}},
		},
		{name: "auto migrate skips an empty batch", events: nil, autoMigrate: true, status: ok},
		{
			name:        "an event this exporter does not handle",
			events:      []exporter.ExportableEvent{unsupportedEvent{key: "x"}},
			autoMigrate: true,
			status:      ok,
		},
		{
			name: "the dataset cannot be created", events: simpleFeature, table: featureTable, autoMigrate: true,
			status:  statuses{dataset: http.StatusInternalServerError},
			wantErr: "create BigQuery dataset", wantLines: []string{datasetsPath},
		},
		{
			name: "the table cannot be created", events: simpleFeature, table: featureTable, autoMigrate: true,
			status:  statuses{dataset: http.StatusOK, table: http.StatusForbidden},
			wantErr: "create BigQuery table", wantLines: []string{datasetsPath, tablesPath},
			wantSchemas: [][]string{featureColumns()},
		},
		{
			name: "the answer to the table creation is not understood", events: simpleFeature, table: featureTable,
			autoMigrate: true, status: statuses{dataset: http.StatusOK, table: http.StatusOK, garbledTable: true},
			wantErr: "create BigQuery table", wantLines: []string{datasetsPath, tablesPath},
			wantSchemas: [][]string{featureColumns()},
		},
		{
			name: "the feature rows cannot be inserted", events: simpleFeature, table: featureTable,
			status:  statuses{insert: http.StatusBadRequest},
			wantErr: "put rows to BigQuery inserter", wantLines: []string{insertFeature},
		},
		{
			name: "the tracking rows cannot be inserted", table: trackingTable,
			events:  []exporter.ExportableEvent{trackingEvent()},
			status:  statuses{insert: http.StatusBadRequest},
			wantErr: "put rows to BigQuery inserter", wantLines: []string{insertTracking},
		},
		{
			name: "a feature value that cannot be marshalled", status: ok, wantErr: unsupportedFunc,
			events: []exporter.ExportableEvent{featureWith(func() {})},
		},
		{
			name: "feature metadata that cannot be marshalled", status: ok, wantErr: unsupportedFunc,
			events: []exporter.ExportableEvent{&exporter.FeatureEvent{
				Kind: fixtures.KindFeature, Value: true, Metadata: map[string]any{fixtures.BadContent: func() {}},
				ContextKind:  "",
				UserKey:      "",
				CreationDate: 0,
				Key:          "",
				Variation:    "",
				Default:      false,
				Version:      "",
				Source:       "",
			}},
		},
		{
			name: "tracking details that cannot be marshalled", status: ok, wantErr: unsupportedFunc,
			events: []exporter.ExportableEvent{&exporter.TrackingEvent{
				Kind: fixtures.KindTracking, TrackingDetails: map[string]any{fixtures.BadContent: func() {}},
				ContextKind:       "",
				UserKey:           "",
				CreationDate:      0,
				Key:               "",
				EvaluationContext: nil,
			}},
		},
		{
			name: "an evaluation context that cannot be marshalled", status: ok, wantErr: unsupportedFunc,
			events: []exporter.ExportableEvent{&exporter.TrackingEvent{
				Kind: fixtures.KindTracking, TrackingDetails: map[string]any{amount: 42},
				EvaluationContext: map[string]any{fixtures.BadContent: func() {}},
				ContextKind:       "",
				UserKey:           "",
				CreationDate:      0,
				Key:               "",
			}},
		},
		{
			name: "credentials that are not usable", events: simpleFeature, table: featureTable, status: ok,
			credentials: []byte("not json"), wantErr: "create BigQuery client",
		},
		{
			name: "rows over the limit of one insert are chunked", events: manyEvents(maxRowsPerInsert + 3),
			table: featureTable, status: ok, wantLines: []string{insertFeature, insertFeature},
			wantRowCounts: map[string][]int{insertFeature: {maxRowsPerInsert, 3}},
		},
		{
			name: "three 3 MiB rows split into two streaming inserts",
			events: []exporter.ExportableEvent{
				sizedFeature("a", threeMiB), sizedFeature("b", threeMiB), sizedFeature("c", threeMiB),
			},
			table: featureTable, status: ok, wantLines: []string{insertFeature, insertFeature},
			wantRowCounts: map[string][]int{insertFeature: {2, 1}},
		},
		{
			name:   "valid 5 MiB ASCII row is inserted",
			events: []exporter.ExportableEvent{sizedFeature("five-mib", fiveMiB)},
			table:  featureTable, status: ok, wantLines: []string{insertFeature},
			wantRowCounts: map[string][]int{insertFeature: {1}},
		},
		{
			name:   "single oversized 9 MiB row is skipped",
			events: []exporter.ExportableEvent{sizedFeature("huge", nineMiB)},
			table:  featureTable, status: ok, wantLines: nil,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runExportCase(t, &tt)
		})
	}
}

// tableOf is the table of the usage test: the one it names, or none for the default table.
func tableOf(none bool) string {
	if none {
		return ""
	}

	return usageTable
}

// A usage record has a table of its own, with TIMESTAMP columns for its instants, and does not mix with another type.
func TestExporter_Export_Usage(t *testing.T) {
	t.Parallel()

	ok := statuses{dataset: http.StatusOK, table: http.StatusOK, insert: http.StatusOK}

	tests := []struct {
		wantRows    map[string][][]sentRow
		name        string
		wantErr     string
		events      []exporter.ExportableEvent
		wantLines   []string
		wantSchemas [][]string
		autoMigrate bool
		noTable     bool
	}{
		{
			name: "a usage record, the wire format pinned as text", events: []exporter.ExportableEvent{usageRecord()},
			wantLines: []string{insertUsage},
			wantRows: map[string][][]sentRow{insertUsage: {{{
				InsertID: "<usage-id>",
				JSON: map[string]any{
					rowKind:        "usage",
					"flag_set":     "tenant",
					rowKey:         usageFlagA,
					"count":        float64(5),
					"last_used":    "2025-06-15T12:00:42.000Z",
					"window_start": "2025-06-15T12:00:00.000Z",
					"window_end":   "2025-06-15T12:01:00.000Z",
					rowCreation:    float64(1749988860),
				},
			}}}},
		},
		{
			name: "the default table of usage records", events: []exporter.ExportableEvent{usageRecord()},
			wantLines: []string{insertDefaultUsage}, noTable: true,
		},
		{
			name: "auto migrate creates the usage table", autoMigrate: true,
			events:    []exporter.ExportableEvent{usageRecord()},
			wantLines: []string{datasetsPath, tablesPath, insertUsage}, wantSchemas: [][]string{usageColumns()},
		},
		{
			name:    "usage records and feature events do not mix",
			events:  []exporter.ExportableEvent{usageRecord(), featureWith(true)},
			wantErr: "mixed event types",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFakeBigQuery(t, ok)
			exp := &bigqueryexporter.Exporter{
				ProjectID:     fakeProject,
				DatasetID:     fixtures.FakeDataset,
				TableName:     tableOf(tt.noTable),
				AutoMigrate:   tt.autoMigrate,
				ClientOptions: []option.ClientOption{option.WithEndpoint(fake.url), option.WithoutAuthentication()},
			}

			err := exp.Export(logctx.With(context.Background(), slog.New(slog.DiscardHandler)), tt.events)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantLines, append([]string(nil), fake.lines()...))

			for line, want := range tt.wantRows {
				assert.Equal(t, want, maskInstance(fake.rows(t, line)))
			}

			if tt.wantSchemas != nil {
				assert.Equal(t, tt.wantSchemas, fake.schemas(t))
			}

			require.NoError(t, exp.Close())
		})
	}
}

// Several goroutines that export at the same time build the client once and every row arrives.
func TestExporter_Export_concurrent(t *testing.T) {
	t.Parallel()

	const goroutines = 50

	fake := newFakeBigQuery(t, statuses{dataset: http.StatusOK, table: http.StatusOK, insert: http.StatusOK})
	exp := &bigqueryexporter.Exporter{
		ProjectID: fakeProject, DatasetID: fixtures.FakeDataset, TableName: featureTable,
		ClientOptions: []option.ClientOption{option.WithEndpoint(fake.url), option.WithoutAuthentication()},
	}

	var wg sync.WaitGroup
	for range goroutines {
		wg.Go(func() {
			assert.NoError(
				t,
				exp.Export(logctx.With(context.Background(), slog.New(slog.DiscardHandler)), []exporter.ExportableEvent{
					featureWith(true),
				}),
			)
		})
	}

	wg.Wait()

	want := make([]string, goroutines)
	for i := range want {
		want[i] = insertFeature
	}

	assert.Equal(t, want, fake.lines())
	require.NoError(t, exp.Close())
}

// The table is ensured, then it is dropped: the next flush fails (and is reported), forgets the table, and the flush
// after it ensures the table again and goes through. Main made the table on every flush.
func TestExporter_Export_TableDroppedIsEnsuredAgain(t *testing.T) {
	t.Parallel()

	fake := newFakeBigQuery(t, statuses{dataset: http.StatusOK, table: http.StatusOK, insert: http.StatusOK})
	exp := &bigqueryexporter.Exporter{
		ProjectID: fakeProject, DatasetID: fixtures.FakeDataset, TableName: featureTable, AutoMigrate: true,
		ClientOptions: []option.ClientOption{option.WithEndpoint(fake.url), option.WithoutAuthentication()},
	}
	ctx := logctx.With(context.Background(), slog.New(slog.DiscardHandler))
	flush := func() error { return exp.Export(ctx, []exporter.ExportableEvent{featureWith(true)}) }

	require.NoError(t, flush())
	require.NoError(t, flush(), "a table that is ensured is not ensured again")

	fake.mu.Lock()
	fake.insertCode = http.StatusNotFound
	fake.mu.Unlock()

	require.Error(t, flush(), "the dropped table fails one flush")

	fake.mu.Lock()
	fake.insertCode = 0
	fake.mu.Unlock()

	require.NoError(t, flush(), "the next flush ensures the table again")
	require.NoError(t, flush())
	assert.Equal(
		t,
		[]string{
			datasetsPath, tablesPath, insertFeature, insertFeature, insertFeature,
			datasetsPath, tablesPath, insertFeature, insertFeature,
		},
		fake.lines(),
	)
	require.NoError(t, exp.Close())
	require.ErrorIs(t, flush(), bigqueryexporter.ErrClosed, "a flush after Close builds no client")
	require.NoError(t, exp.Close())
}

// A client that cannot be built is not kept: the third flush builds it.
func TestExporter_Export_InitFailsTwiceThenWorks(t *testing.T) {
	t.Parallel()

	fake := newFakeBigQuery(t, statuses{dataset: http.StatusOK, table: http.StatusOK, insert: http.StatusOK})
	exp := &bigqueryexporter.Exporter{
		ProjectID: fakeProject, DatasetID: fixtures.FakeDataset, TableName: featureTable,
		ClientOptions: []option.ClientOption{
			option.WithAuthCredentialsJSON(option.ServiceAccount, []byte("not json")),
		},
	}
	ctx := logctx.With(context.Background(), slog.New(slog.DiscardHandler))

	for range 2 {
		require.Error(t, exp.Export(ctx, []exporter.ExportableEvent{featureWith(true)}))
	}

	exp.ClientOptions = []option.ClientOption{option.WithEndpoint(fake.url), option.WithoutAuthentication()}

	require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{featureWith(true)}))
	assert.Equal(t, []string{insertFeature}, fake.lines())
	require.NoError(t, exp.Close())
}

func TestExporter_Close(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// export makes the exporter build its client before Close.
		export bool
		calls  int
	}{
		{name: "an initialised exporter closes its client", export: true, calls: 2},
		{name: "an exporter that never exported has nothing to close", export: false, calls: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFakeBigQuery(t, statuses{insert: http.StatusOK})
			exp := &bigqueryexporter.Exporter{
				ProjectID: fakeProject, DatasetID: fixtures.FakeDataset, TableName: featureTable,
				ClientOptions: []option.ClientOption{option.WithEndpoint(fake.url), option.WithoutAuthentication()},
			}

			if tt.export {
				require.NoError(
					t,
					exp.Export(
						logctx.With(context.Background(), slog.New(slog.DiscardHandler)),
						[]exporter.ExportableEvent{featureWith(true)},
					),
				)
			}

			errs := make([]error, 0, tt.calls)
			for range tt.calls {
				errs = append(errs, exp.Close())
			}

			assert.Equal(t, make([]error, tt.calls), errs)
		})
	}
}

// featureWith is a feature event that carries only its kind and a value: every other field is its zero value.
func featureWith(value any) *exporter.FeatureEvent {
	return &exporter.FeatureEvent{
		Kind:         fixtures.KindFeature,
		ContextKind:  "",
		UserKey:      "",
		CreationDate: 0,
		Key:          "",
		Variation:    "",
		Value:        value,
		Default:      false,
		Version:      "",
		Source:       "",
		Metadata:     nil,
	}
}

// trackingEvent is a tracking event that carries only its kind: every other field is its zero value.
func trackingEvent() *exporter.TrackingEvent {
	return &exporter.TrackingEvent{
		Kind:              fixtures.KindTracking,
		ContextKind:       "",
		UserKey:           "",
		CreationDate:      0,
		Key:               "",
		EvaluationContext: nil,
		TrackingDetails:   nil,
	}
}

// The insert id of a usage row is the same on every retry of a record and differs between replicas, windows and
// flags: BigQuery drops rows with the same id, and every usage row is a count that must be kept.
func TestExporter_Export_UsageInsertID(t *testing.T) {
	t.Parallel()

	ok := statuses{dataset: http.StatusOK, table: http.StatusOK, insert: http.StatusOK}
	start := usageRecord()

	// the same flag and flag set, a window of the same replica that ends 300 ms later: in the same second as the first
	from := usageStart().Add(300 * time.Millisecond)
	later := exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     usageTenant,
		Key:         usageFlagA,
		Count:       7,
		LastUsed:    from,
		WindowStart: from,
		WindowEnd:   from.Add(time.Minute),
	})

	send := func(exp *bigqueryexporter.Exporter, fake *fakeBigQuery, events ...exporter.ExportableEvent) []string {
		require.NoError(t, exp.Export(logctx.With(context.Background(), slog.New(slog.DiscardHandler)), events))

		batches := fake.rows(t, insertDefaultUsage)
		last := batches[len(batches)-1]
		ids := make([]string, 0, len(last))

		for _, row := range last {
			ids = append(ids, row.InsertID)
		}

		return ids
	}

	newExporter := func(fake *fakeBigQuery) *bigqueryexporter.Exporter {
		return &bigqueryexporter.Exporter{
			ProjectID:     fakeProject,
			DatasetID:     fixtures.FakeDataset,
			ClientOptions: []option.ClientOption{option.WithEndpoint(fake.url), option.WithoutAuthentication()},
		}
	}

	fake := newFakeBigQuery(t, ok)
	replicaA, replicaB := newExporter(fake), newExporter(fake)

	first := send(replicaA, fake, start)
	retry := send(replicaA, fake, start)
	otherReplica := send(replicaB, fake, start)
	otherWindow := send(replicaA, fake, later)

	assert.Equal(t, first, retry, "a retry of a record keeps its id")
	assert.NotEqual(t, first, otherReplica, "two replicas, the same window: two ids")
	assert.NotEqual(t, first, otherWindow, "two windows of one replica: two ids")

	require.NoError(t, replicaA.Close())
	require.NoError(t, replicaB.Close())
}

// The insert id of a usage row has one length, 64 characters, whatever the flag set and the key: BigQuery limits
// the length of an insert id. It still tells every identifying field apart.
func TestExporter_Export_UsageInsertIDLength(t *testing.T) {
	t.Parallel()

	ok := statuses{dataset: http.StatusOK, table: http.StatusOK, insert: http.StatusOK}
	fake := newFakeBigQuery(t, ok)
	exp := &bigqueryexporter.Exporter{
		ProjectID:     fakeProject,
		DatasetID:     fixtures.FakeDataset,
		ClientOptions: []option.ClientOption{option.WithEndpoint(fake.url), option.WithoutAuthentication()},
	}
	start := usageStart()
	long := strings.Repeat("k", 2000)

	record := func(set, key string, from time.Time) *exporter.UsageEvent {
		return exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     set,
			Key:         key,
			Count:       1,
			LastUsed:    from,
			WindowStart: from,
			WindowEnd:   from.Add(time.Minute),
		})
	}

	events := []exporter.ExportableEvent{
		record("a", "b", start),
		record(long, "b", start),
		record("a", long, start),
		record(long, long, start),
		record("a", "b", start), // the same record twice
		record("ab", "c", start),
		record("a", "bc", start), // the same text as the one before, split elsewhere
		record("a", "b", start.Add(time.Minute)),
	}

	require.NoError(t, exp.Export(logctx.With(context.Background(), slog.New(slog.DiscardHandler)), events))
	require.NoError(t, exp.Close())

	batches := fake.rows(t, insertDefaultUsage)
	require.Len(t, batches, 1)
	require.Len(t, batches[0], len(events))

	ids := make([]string, 0, len(events))

	for _, row := range batches[0] {
		assert.Len(t, row.InsertID, 64)
		ids = append(ids, row.InsertID)
	}

	assert.Equal(t, ids[0], ids[4], "the same record has the same id")

	seen := map[string]int{}

	for i, id := range ids {
		if i == 4 {
			continue
		}

		prev, dup := seen[id]
		assert.False(t, dup, "records %d and %d share an id", prev, i)

		seen[id] = i
	}
}

// With AutoMigrate the dataset and the table are made sure of once: the flushes after the first only insert.
func TestExporter_Export_EnsuresTheTableOnce(t *testing.T) {
	t.Parallel()

	fake := newFakeBigQuery(t, statuses{dataset: http.StatusOK, table: http.StatusOK, insert: http.StatusOK})
	exp := &bigqueryexporter.Exporter{
		ProjectID: fakeProject, DatasetID: fixtures.FakeDataset, TableName: featureTable, AutoMigrate: true,
		ClientOptions: []option.ClientOption{option.WithEndpoint(fake.url), option.WithoutAuthentication()},
	}

	ctx := logctx.With(context.Background(), slog.New(slog.DiscardHandler))

	for range 3 {
		require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{featureWith(true)}))
	}

	assert.Equal(t, []string{datasetsPath, tablesPath, insertFeature, insertFeature, insertFeature}, fake.lines())
	require.NoError(t, exp.Close())
}

// A client that could not be built is built again by the next flush: one bad answer does not stop the exporter for
// good.
func TestExporter_Export_RetriesAFailedInit(t *testing.T) {
	t.Parallel()

	fake := newFakeBigQuery(t, statuses{dataset: http.StatusOK, table: http.StatusOK, insert: http.StatusOK})
	exp := &bigqueryexporter.Exporter{
		ProjectID: fakeProject, DatasetID: fixtures.FakeDataset, TableName: featureTable,
		GoogleCredentials: []byte("not json"),
		ClientOptions:     []option.ClientOption{option.WithEndpoint(fake.url), option.WithoutAuthentication()},
	}

	ctx := logctx.With(context.Background(), slog.New(slog.DiscardHandler))

	require.ErrorContains(t, exp.Export(ctx, []exporter.ExportableEvent{featureWith(true)}), "create BigQuery client")

	exp.GoogleCredentials = nil

	require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{featureWith(true)}))
	assert.Equal(t, []string{insertFeature}, fake.lines())
	require.NoError(t, exp.Close())
}

// After Close every Export answers ErrClosed first, whatever the batch holds.
func TestExporter_Export_ClosedChecksFirst(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		events []exporter.ExportableEvent
	}{
		{name: "nil batch", events: nil},
		{name: "empty batch", events: []exporter.ExportableEvent{}},
		{name: "unsupported only", events: []exporter.ExportableEvent{unsupportedEvent{}}},
		{name: "supported", events: []exporter.ExportableEvent{featureWith(true)}},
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

			require.NoError(t, exp.Close())
			require.ErrorIs(t, exp.Export(ctx, tt.events), bigqueryexporter.ErrClosed)
		})
	}
}
