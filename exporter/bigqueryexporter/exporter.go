package bigqueryexporter

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"sync"

	"cloud.google.com/go/bigquery"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/googlecreds"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

var (
	errBigqueryExporterReceivedMixed = errors.New("bigquery exporter received mixed event types")
)

const (
	defaultTableName      = "feature_flag_evaluations"
	defaultUsageTableName = "flag_usage"

	featureEventType  = "feature"
	trackingEventType = "tracking"
	usageEventType    = "usage"

	// maxRowsPerInsert bounds the number of rows sent in a single streaming
	// insert request. BigQuery limits a streaming insert to 50,000 rows (and
	// 10MB) per request, so we chunk well below that ceiling. The relay proxy's
	// default MaxEventInMemory (100,000) can exceed the limit in a single flush.
	maxRowsPerInsert = 10000

	// Column names shared between the row builders and the table schemas.
	colKind              = "kind"
	colContextKind       = "context_kind"
	colUserKey           = "user_key"
	colCreationDate      = "creation_date"
	colKey               = "key"
	colVariation         = "variation"
	colValue             = "value"
	colDefault           = "default"
	colVersion           = "version"
	colSource            = "source"
	colMetadata          = "metadata"
	colTrackingDetails   = "tracking_details"
	colEvaluationContext = "evaluation_context"
	colFlagSet           = "flag_set"
	colCount             = "count"
	colLastUsed          = "last_used"
	colWindowStart       = "window_start"
	colWindowEnd         = "window_end"
)

var _ exporter.Exporter = &Exporter{}

type bigQueryClient interface {
	Put(ctx context.Context, dataset, table string, src any) error
	EnsureTable(ctx context.Context, dataset, table string, schema bigquery.Schema) error
	Close() error
}

type rowSaver struct {
	values   map[string]bigquery.Value
	insertID string
}

func (r rowSaver) Save() (map[string]bigquery.Value, string, error) {
	// Returning a deterministic insertID keeps BigQuery's best-effort
	// de-duplication enabled: if Put retries a request that BigQuery already
	// accepted, rows sharing the same insertID are dropped rather than
	// duplicated. An empty insertID would disable de-duplication.
	return r.values, r.insertID, nil
}

// Exporter streams events to Google BigQuery.
type Exporter struct {
	// client is the initialized BigQuery client.
	client bigQueryClient
	// ProjectID is the ID of the GCP project containing the BigQuery dataset.
	ProjectID string
	// DatasetID is the BigQuery dataset receiving the events.
	DatasetID string
	// TableName is the table receiving events for this exporter instance.
	// Default: feature_flag_evaluations
	TableName string
	// instance is the random id of this exporter, part of the insert id of its usage rows (see usageInsertID). It is
	// not written to a row.
	instance string
	// GoogleCredentials is an optional Google credentials JSON.
	// If empty, Application Default Credentials are used.
	GoogleCredentials []byte
	// ClientOptions are more options of the BigQuery client, applied after the credentials: a custom endpoint, a
	// transport. Empty by default.
	ClientOptions []option.ClientOption
	// initMu guards client and ensured: the client is built by the first flush that can build it (a failed build is
	// tried again by the next one), and a table is made sure of once.
	initMu sync.Mutex
	// ensured is the tables that EnsureTable has made sure of; a failed insert forgets its table.
	ensured map[string]struct{}
	// instanceOnce makes instance at the first use of the exporter.
	instanceOnce sync.Once
	// AutoMigrate creates the dataset and tables with the expected schema if they do not exist.
	AutoMigrate bool
}

// Export streams events to the configured BigQuery table.
func (e *Exporter) Export(
	ctx context.Context,
	events []exporter.ExportableEvent,
) error {
	batch, err := e.buildRows(events)
	if err != nil {
		return err
	}

	if len(batch.rows) == 0 {
		return nil
	}

	client, initClientErr := e.initClient(ctx)
	if initClientErr != nil {
		return initClientErr
	}

	return e.exportRows(ctx, client, e.tableName(batch.eventType), batch.schema, batch.rows)
}

// IsBulk returns true because BigQuery rows are flushed in batches.
func (*Exporter) IsBulk() bool {
	return true
}

// Close closes the BigQuery client of the exporter. It does nothing for an exporter that never exported, and it can
// be called more than once. It must not run at the same time as Export, and the exporter must not be used after it:
// the relay calls it after the final flush.
func (e *Exporter) Close() error {
	e.initMu.Lock()
	client := e.client
	e.client = nil
	e.ensured = nil
	e.initMu.Unlock()

	if client == nil {
		return nil
	}

	return errors.Join(client.Close())
}

// tableName is the table of the events of the type: the one that is set, else the default table of the type (the usage
// records have a schema of their own, so they never share the table of the feature events).
func (e *Exporter) tableName(eventType string) string {
	switch {
	case e.TableName != "":
		return e.TableName
	case eventType == usageEventType:
		return defaultUsageTableName
	default:
		return defaultTableName
	}
}

// initClient returns the client, built by the first call that can build it.
func (e *Exporter) initClient(ctx context.Context) (bigQueryClient, error) {
	e.initMu.Lock()
	defer e.initMu.Unlock()

	if e.client != nil {
		return e.client, nil
	}

	var opts []option.ClientOption
	if len(e.GoogleCredentials) > 0 {
		opts = append(
			opts,
			option.WithAuthCredentialsJSON(googlecreds.Type(e.GoogleCredentials), e.GoogleCredentials),
		)
	}

	opts = append(opts, e.ClientOptions...)

	client, err := newBigQueryClient(ctx, e.ProjectID, opts...)
	if err != nil {
		// not stored: a nil *realBigQueryClient in the interface is not a nil client, Close would call it
		return nil, err
	}

	e.client = client

	return client, nil
}

// ensureTable makes sure of the table once: the next flush of a table that is made sure of does no call.
func (e *Exporter) ensureTable(ctx context.Context, client bigQueryClient, table string, schema bigquery.Schema) error {
	e.initMu.Lock()
	defer e.initMu.Unlock()

	if _, done := e.ensured[table]; done {
		return nil
	}

	err := client.EnsureTable(ctx, e.DatasetID, table, schema)
	if err != nil {
		return fmt.Errorf("ensure BigQuery table: %w", err)
	}

	if e.ensured == nil {
		e.ensured = make(map[string]struct{})
	}

	e.ensured[table] = struct{}{}

	return nil
}

func (e *Exporter) forgetTable(table string) {
	e.initMu.Lock()
	delete(e.ensured, table)
	e.initMu.Unlock()
}

// rowBatch is the rows of the events of one type, with the schema and the type.
type rowBatch struct {
	schema    bigquery.Schema
	eventType string
	rows      []rowSaver
}

func (e *Exporter) buildRows(events []exporter.ExportableEvent) (rowBatch, error) {
	rows := make([]rowSaver, 0, len(events))
	eventType := ""

	for _, event := range events {
		row, rowType, err := e.buildRow(event)
		if err != nil {
			return rowBatch{}, err
		}

		if rowType == "" {
			// Skip events this exporter does not handle.
			continue
		}

		if eventType == "" {
			eventType = rowType
		}

		if eventType != rowType {
			return rowBatch{}, errBigqueryExporterReceivedMixed
		}

		rows = append(rows, row)
	}

	return rowBatch{rows: rows, schema: schemaForEventType(eventType), eventType: eventType}, nil
}

// buildRow converts a single exportable event into a BigQuery row and reports
// the event type it belongs to. The returned event type is empty for events
// this exporter does not handle.
func (e *Exporter) buildRow(event exporter.ExportableEvent) (rowSaver, string, error) {
	switch evt := event.(type) {
	case *exporter.FeatureEvent:
		row, err := featureEventRow(evt)

		return row, featureEventType, err
	case *exporter.TrackingEvent:
		row, err := trackingEventRow(evt)

		return row, trackingEventType, err
	case *exporter.UsageEvent:
		return usageEventRow(evt, e.instanceID()), usageEventType, nil
	default:
		return rowSaver{}, "", nil
	}
}

// schemaForEventType returns the BigQuery schema matching the resolved event
// type, or nil when no rows were produced.
func schemaForEventType(eventType string) bigquery.Schema {
	switch eventType {
	case featureEventType:
		return featureEventSchema()
	case trackingEventType:
		return trackingEventSchema()
	case usageEventType:
		return usageEventSchema()
	default:
		return nil
	}
}

func (e *Exporter) exportRows(
	ctx context.Context,
	client bigQueryClient,
	table string,
	schema bigquery.Schema,
	rows []rowSaver,
) error {
	if e.AutoMigrate {
		err := e.ensureTable(ctx, client, table, schema)
		if err != nil {
			return err
		}
	}

	// Chunk rows to stay under BigQuery's per-request streaming-insert limits.
	for start := 0; start < len(rows); start += maxRowsPerInsert {
		end := min(start+maxRowsPerInsert, len(rows))

		err := client.Put(ctx, e.DatasetID, table, rows[start:end])
		if err != nil {
			// the table may be gone: the next flush makes sure of it again
			e.forgetTable(table)

			return fmt.Errorf("insert rows into BigQuery: %w", err)
		}
	}

	return nil
}

// insertID builds a deterministic best-effort de-duplication ID for a row so
// that BigQuery drops duplicates when Put retries an already-accepted request.
func insertID(event exporter.ExportableEvent) string {
	return fmt.Sprintf("%s|%s|%d", event.GetKey(), event.GetUserKey(), event.GetCreationDate())
}

// instanceID is the random id of this exporter, made once. It tells the rows of replicas apart: no host name, and
// nothing a reader of the table can use.
func (e *Exporter) instanceID() string {
	e.instanceOnce.Do(func() { e.instance = rand.Text() })

	return e.instance
}

// usageInsertID is the de-duplication id of a usage row. The row is a count that a sink adds up over the replicas and
// the windows, so the id must be unique per record: it is made of the instance id of the exporter (two replicas whose
// windows end in the same second must not share an id), the start and the end of the window, the flag set and the
// flag. Each field goes into a SHA-256 sum behind its length, so that two records never hash the same bytes, and the
// id is the hex form of the sum: always 64 characters (BigQuery allows 128), however long the flag set and the key are.
// It is the same on every retry of a record, which is what makes BigQuery drop a repeated insert.
func usageInsertID(event *exporter.UsageEvent, instance string) string {
	sum := sha256.New()

	for _, field := range []string{instance, event.WindowStart, event.WindowEnd, event.FlagSet, event.Key} {
		_, _ = fmt.Fprintf(sum, "%d:%s", len(field), field)
	}

	return hex.EncodeToString(sum.Sum(nil))
}

func featureEventRow(event *exporter.FeatureEvent) (rowSaver, error) {
	value, err := jsonString(event.Value)
	if err != nil {
		return rowSaver{}, err
	}

	metadata, err := jsonString(event.Metadata)
	if err != nil {
		return rowSaver{}, err
	}

	return rowSaver{
		values: map[string]bigquery.Value{
			colKind:         event.Kind,
			colContextKind:  event.ContextKind,
			colUserKey:      event.UserKey,
			colCreationDate: event.CreationDate,
			colKey:          event.Key,
			colVariation:    event.Variation,
			colValue:        value,
			colDefault:      event.Default,
			colVersion:      event.Version,
			colSource:       event.Source,
			colMetadata:     metadata,
		},
		insertID: insertID(event),
	}, nil
}

func trackingEventRow(event *exporter.TrackingEvent) (rowSaver, error) {
	trackingDetails, err := jsonString(event.TrackingDetails)
	if err != nil {
		return rowSaver{}, err
	}

	evaluationContext, err := jsonString(event.EvaluationContext)
	if err != nil {
		return rowSaver{}, err
	}

	return rowSaver{
		values: map[string]bigquery.Value{
			colKind:              event.Kind,
			colContextKind:       event.ContextKind,
			colUserKey:           event.UserKey,
			colCreationDate:      event.CreationDate,
			colKey:               event.Key,
			colTrackingDetails:   trackingDetails,
			colEvaluationContext: evaluationContext,
		},
		insertID: insertID(event),
	}, nil
}

// usageEventRow is the row of a usage record: the instants are TIMESTAMP values in UTC.
func usageEventRow(event *exporter.UsageEvent, instance string) rowSaver {
	return rowSaver{
		values: map[string]bigquery.Value{
			colKind:         event.Kind,
			colFlagSet:      event.FlagSet,
			colKey:          event.Key,
			colCount:        event.Count,
			colLastUsed:     event.LastUsed,
			colWindowStart:  event.WindowStart,
			colWindowEnd:    event.WindowEnd,
			colCreationDate: event.CreationDate,
		},
		insertID: usageInsertID(event, instance),
	}
}

func jsonString(value any) (string, error) {
	b, err := jsonv2.Marshal(value, jsonkit.Wire())
	if err != nil {
		return "", fmt.Errorf("marshal BigQuery JSON field: %w", err)
	}

	return string(b), nil
}

func featureEventSchema() bigquery.Schema {
	return bigquery.Schema{
		{Name: colKind, Type: bigquery.StringFieldType},
		{Name: colContextKind, Type: bigquery.StringFieldType},
		{Name: colUserKey, Type: bigquery.StringFieldType},
		{Name: colCreationDate, Type: bigquery.IntegerFieldType},
		{Name: colKey, Type: bigquery.StringFieldType},
		{Name: colVariation, Type: bigquery.StringFieldType},
		{Name: colValue, Type: bigquery.JSONFieldType},
		{Name: colDefault, Type: bigquery.BooleanFieldType},
		{Name: colVersion, Type: bigquery.StringFieldType},
		{Name: colSource, Type: bigquery.StringFieldType},
		{Name: colMetadata, Type: bigquery.JSONFieldType},
	}
}

func trackingEventSchema() bigquery.Schema {
	return bigquery.Schema{
		{Name: colKind, Type: bigquery.StringFieldType},
		{Name: colContextKind, Type: bigquery.StringFieldType},
		{Name: colUserKey, Type: bigquery.StringFieldType},
		{Name: colCreationDate, Type: bigquery.IntegerFieldType},
		{Name: colKey, Type: bigquery.StringFieldType},
		{Name: colTrackingDetails, Type: bigquery.JSONFieldType},
		{Name: colEvaluationContext, Type: bigquery.JSONFieldType},
	}
}

func usageEventSchema() bigquery.Schema {
	return bigquery.Schema{
		{Name: colKind, Type: bigquery.StringFieldType},
		{Name: colFlagSet, Type: bigquery.StringFieldType},
		{Name: colKey, Type: bigquery.StringFieldType},
		{Name: colCount, Type: bigquery.IntegerFieldType},
		{Name: colLastUsed, Type: bigquery.TimestampFieldType},
		{Name: colWindowStart, Type: bigquery.TimestampFieldType},
		{Name: colWindowEnd, Type: bigquery.TimestampFieldType},
		{Name: colCreationDate, Type: bigquery.IntegerFieldType},
	}
}

func newBigQueryClient(
	ctx context.Context,
	projectID string,
	opts ...option.ClientOption,
) (*realBigQueryClient, error) {
	client, err := bigquery.NewClient(ctx, projectID, opts...)
	if err != nil {
		return nil, fmt.Errorf("create BigQuery client: %w", err)
	}

	return &realBigQueryClient{client: client}, nil
}

type realBigQueryClient struct {
	client *bigquery.Client
}

func (c *realBigQueryClient) Inserter(dataset, table string) *bigquery.Inserter {
	return c.client.Dataset(dataset).Table(table).Inserter()
}

func (c *realBigQueryClient) Put(ctx context.Context, dataset, table string, src any) error {
	err := c.Inserter(dataset, table).Put(ctx, src)
	if err != nil {
		return fmt.Errorf("put rows to BigQuery inserter: %w", err)
	}

	return nil
}

func (c *realBigQueryClient) EnsureTable(
	ctx context.Context,
	dataset, table string,
	schema bigquery.Schema,
) error {
	bqDataset := c.client.Dataset(dataset)

	err := bqDataset.Create(ctx, nil)
	if err != nil && !isAlreadyExists(err) {
		return fmt.Errorf("create BigQuery dataset: %w", err)
	}

	err = bqDataset.Table(table).Create(ctx, &bigquery.TableMetadata{Schema: schema})
	if err != nil && !isAlreadyExists(err) {
		return fmt.Errorf("create BigQuery table: %w", err)
	}

	return nil
}

// Close releases the client. bigquery.Client.Close can only fail when the storage read client was enabled with
// EnableStorageReadClient, which this exporter never does, so the error is always nil.
// [errors.Join] passes nil through and wraps an error, so there is no branch that no input can reach.
func (c *realBigQueryClient) Close() error {
	return errors.Join(c.client.Close())
}

func isAlreadyExists(err error) bool {
	if googleErr, ok := errors.AsType[*googleapi.Error](err); ok {
		return googleErr.Code == http.StatusConflict
	}

	return false
}

// compile-time check of the interface implemented by the type.
var _ bigquery.ValueSaver = rowSaver{}
