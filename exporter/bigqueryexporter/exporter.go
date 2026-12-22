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
	"strconv"
	"sync"
	"time"

	"cloud.google.com/go/bigquery"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/googlecreds"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// constructionBound limits the construction of the client when the flush has no deadline of its own.
const constructionBound = 30 * time.Second

// ErrClosed is returned by a flush that comes after Close: the exporter builds no client again.
var ErrClosed = errors.New("the BigQuery exporter is closed")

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
	// maxBytesPerInsert stays under BigQuery's 10 MiB per-request streaming insert limit after JSON encoding.
	maxBytesPerInsert = 8 * 1024 * 1024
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
	values    map[string]bigquery.Value
	insertID  string
	wireBytes int
}

type byteCounter int

func (c *byteCounter) Write(p []byte) (int, error) {
	*c += byteCounter(len(p))

	return len(p), nil
}

type wireRow struct {
	Values   map[string]bigquery.Value `json:"json"`
	InsertID string                    `json:"insertId"`
}

// encodedRowBytes measures the exact JSON-encoded wire size of one streaming insert row.
func encodedRowBytes(values map[string]bigquery.Value, insertID string) (int, error) {
	var count byteCounter

	err := jsonv2.MarshalWrite(&count, wireRow{InsertID: insertID, Values: values}, jsonkit.Wire())
	if err != nil {
		return 0, fmt.Errorf("measure BigQuery row size: %w", err)
	}

	return int(count), nil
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
	client            *realBigQueryClient
	ensured           map[string]struct{}
	ProjectID         string
	DatasetID         string
	TableName         string
	instance          string
	GoogleCredentials []byte
	ClientOptions     []option.ClientOption
	instanceOnce      sync.Once
	initMu            sync.Mutex
	AutoMigrate       bool
	closed            bool
}

// Export streams events to the configured BigQuery table.
func (e *Exporter) Export(
	ctx context.Context,
	events []exporter.ExportableEvent,
) error {
	if e.isClosed() {
		return ErrClosed
	}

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
// be called more than once. A flush after Close returns [ErrClosed] and builds no client. It must not run at the same
// time as Export: the relay calls it after the final flush.
func (e *Exporter) Close() error {
	e.initMu.Lock()
	client := e.client
	e.client = nil
	e.ensured = nil
	e.closed = true
	e.initMu.Unlock()

	if client == nil {
		return nil
	}

	return errors.Join(client.Close())
}

// isClosed reports whether Close was called.
func (e *Exporter) isClosed() bool {
	e.initMu.Lock()
	defer e.initMu.Unlock()

	return e.closed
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

// initClient returns the client, built by the first call that can build it. A flush works with the client it got, so
// a Close that comes meanwhile does not take it from under the flush.
func (e *Exporter) initClient(ctx context.Context) (*realBigQueryClient, error) {
	e.initMu.Lock()
	defer e.initMu.Unlock()

	if e.closed {
		return nil, ErrClosed
	}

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

	// The client outlives the flush that builds it: it keeps the values of the context, not its cancellation. Only the
	// construction is bounded (to the time left to the flush, else 30 s), so that a blocking dial does not hold initMu
	// for ever; with the pinned libraries the built client does not keep this context.
	bound := constructionBound
	if deadline, ok := ctx.Deadline(); ok {
		bound = max(time.Until(deadline), 0)
	}

	buildCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bound)
	defer cancel()

	client, err := newBigQueryClient(buildCtx, e.ProjectID, opts...)
	if err != nil {
		// not stored: a nil *realBigQueryClient in the interface is not a nil client, Close would call it
		return nil, err
	}

	e.client = client

	return client, nil
}

// ensureTable makes sure of the table once: the next flush of a table that is made sure of does no call. The lock is
// not held during the call to BigQuery, so a Close or another flush does not wait for it.
func (e *Exporter) ensureTable(
	ctx context.Context, client bigQueryClient, table string, schema bigquery.Schema,
) error {
	e.initMu.Lock()
	_, done := e.ensured[table]
	e.initMu.Unlock()

	if done {
		return nil
	}

	err := client.EnsureTable(ctx, e.DatasetID, table, schema)
	if err != nil {
		return fmt.Errorf("ensure BigQuery table: %w", err)
	}

	e.initMu.Lock()
	defer e.initMu.Unlock()

	// an exporter that was closed meanwhile keeps no state
	if e.closed {
		return nil
	}

	if e.ensured == nil {
		e.ensured = make(map[string]struct{})
	}

	e.ensured[table] = struct{}{}

	return nil
}

// put inserts the rows with the client of the flush.
func (e *Exporter) put(ctx context.Context, client bigQueryClient, table string, rows []rowSaver) error {
	err := client.Put(ctx, e.DatasetID, table, rows)
	if err != nil {
		return fmt.Errorf("put rows: %w", err)
	}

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

	seen := make(map[evaluationKey]int, len(events))
	instance := e.instanceID()

	for _, event := range events {
		key := evaluationKey{flag: event.GetKey(), user: event.GetUserKey(), date: event.GetCreationDate()}
		place := rowPlace{instance: instance, occurrence: seen[key]}
		seen[key]++

		row, rowType, err := e.buildRow(event, place)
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
func (*Exporter) buildRow(event exporter.ExportableEvent, place rowPlace) (rowSaver, string, error) {
	switch evt := event.(type) {
	case *exporter.FeatureEvent:
		row, err := featureEventRow(evt, place)

		return row, featureEventType, err
	case *exporter.TrackingEvent:
		row, err := trackingEventRow(evt, place)

		return row, trackingEventType, err
	case *exporter.UsageEvent:
		row, err := usageEventRow(evt, place.instance)

		return row, usageEventType, err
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

	// Chunk rows to stay under BigQuery's per-request row and byte streaming-insert limits.
	start := 0
	skipped := 0

	for start < len(rows) {
		if rows[start].wireBytes > maxBytesPerInsert {
			skipped++
			start++

			continue
		}

		end := nextInsertEnd(rows, start)

		err := e.put(ctx, client, table, rows[start:end])
		if err != nil {
			// the table may be gone: the next flush makes sure of it again
			e.forgetTable(table)

			if skipped > 0 {
				exporter.ReportSkipped(ctx, skipped)
			}

			return fmt.Errorf("insert rows into BigQuery: %w", err)
		}

		start = end
	}

	if skipped > 0 {
		exporter.ReportSkipped(ctx, skipped)
	}

	return nil
}

func nextInsertEnd(rows []rowSaver, start int) int {
	end := start
	bytesUsed := 0

	for end < len(rows) && end-start < maxRowsPerInsert {
		size := rows[end].wireBytes
		if size > maxBytesPerInsert {
			break
		}

		if end > start && bytesUsed+size > maxBytesPerInsert {
			break
		}

		bytesUsed += size
		end++
	}

	return end
}

// evaluationKey is what the id of a row is made of besides the exporter: the flag, the user and the date.
type evaluationKey struct {
	flag string
	user string
	date int64
}

// rowPlace says where a row comes from: the exporter, and how many events of the same flag, user and second come
// before it in the same batch (0 for the first).
type rowPlace struct {
	instance   string
	occurrence int
}

// insertID builds the best-effort de-duplication ID of a row: BigQuery drops the rows that have an id it has seen
// lately, so a retry of a request that it already took does not make duplicates. An evaluation has no identity of its
// own (its date is in seconds, so the same flag and user can be evaluated twice in one second): the id is made of the
// exporter, the key, the user and the date, and the number of the event among those of the same key, user and date in
// its batch. The store hands a failed batch back with the same events in the same order, so the ids of a retry by this
// exporter are the ones of the first try. Scope: an event has nothing finer than the second and the store gives the
// exporter no offset, so two events with the same key, user and second in two different batches share an id, and
// BigQuery may drop the second (its de-duplication is best effort, about a minute). The instance id is random for each
// process: a retry by another process, or after a restart, has other ids.
// Each field goes into a SHA-256 sum behind its length, and the id is its hex form: always
// 64 characters (BigQuery allows 128), however long the key and the user are.
func insertID(event exporter.ExportableEvent, place rowPlace) string {
	return hashFields(
		place.instance, strconv.Itoa(place.occurrence),
		event.GetKey(), event.GetUserKey(), strconv.FormatInt(event.GetCreationDate(), 10),
	)
}

// decimal is the base of the lengths in the bytes that an insert id hashes.
const decimal = 10

// hashFields is the hex SHA-256 sum of the fields, each written as its length, a colon and its text. The bytes go
// through a scratch buffer on the stack (it grows only for fields that do not fit), so the cost of an id is the
// string that it returns.
func hashFields(fields ...string) string {
	var scratch [256]byte

	buf := scratch[:0]

	for _, field := range fields {
		buf = strconv.AppendInt(buf, int64(len(field)), decimal)
		buf = append(buf, ':')
		buf = append(buf, field...)
	}

	sum := sha256.Sum256(buf)

	return hex.EncodeToString(sum[:])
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
	return hashFields(instance, event.WindowStart, event.WindowEnd, event.FlagSet, event.Key)
}

func featureEventRow(event *exporter.FeatureEvent, place rowPlace) (rowSaver, error) {
	value, err := jsonString(event.Value)
	if err != nil {
		return rowSaver{}, err
	}

	metadata, err := jsonString(event.Metadata)
	if err != nil {
		return rowSaver{}, err
	}

	values := map[string]bigquery.Value{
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
	}
	id := insertID(event, place)

	size, err := encodedRowBytes(values, id)
	if err != nil {
		return rowSaver{}, err
	}

	return rowSaver{values: values, insertID: id, wireBytes: size}, nil
}

func trackingEventRow(event *exporter.TrackingEvent, place rowPlace) (rowSaver, error) {
	trackingDetails, err := jsonString(event.TrackingDetails)
	if err != nil {
		return rowSaver{}, err
	}

	evaluationContext, err := jsonString(event.EvaluationContext)
	if err != nil {
		return rowSaver{}, err
	}

	values := map[string]bigquery.Value{
		colKind:              event.Kind,
		colContextKind:       event.ContextKind,
		colUserKey:           event.UserKey,
		colCreationDate:      event.CreationDate,
		colKey:               event.Key,
		colTrackingDetails:   trackingDetails,
		colEvaluationContext: evaluationContext,
	}
	id := insertID(event, place)

	size, err := encodedRowBytes(values, id)
	if err != nil {
		return rowSaver{}, err
	}

	return rowSaver{values: values, insertID: id, wireBytes: size}, nil
}

// usageEventRow is the row of a usage record: the instants are TIMESTAMP values in UTC.
func usageEventRow(event *exporter.UsageEvent, instance string) (rowSaver, error) {
	values := map[string]bigquery.Value{
		colKind:         event.Kind,
		colFlagSet:      event.FlagSet,
		colKey:          event.Key,
		colCount:        event.Count,
		colLastUsed:     event.LastUsed,
		colWindowStart:  event.WindowStart,
		colWindowEnd:    event.WindowEnd,
		colCreationDate: event.CreationDate,
	}
	id := usageInsertID(event, instance)

	size, err := encodedRowBytes(values, id)
	if err != nil {
		return rowSaver{}, err
	}

	return rowSaver{values: values, insertID: id, wireBytes: size}, nil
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
