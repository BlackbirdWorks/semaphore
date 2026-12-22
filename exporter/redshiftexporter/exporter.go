package redshiftexporter

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/redshiftdata"
	"github.com/aws/aws-sdk-go-v2/service/redshiftdata/types"
	"github.com/aws/smithy-go"
	smithyjson "github.com/aws/smithy-go/encoding/json"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
)

const (
	// Sizes, in bytes, of the text columns of the events table.
	maxKindBytes      = 50
	maxUserKeyBytes   = 512
	maxKeyBytes       = 256
	maxShortTextBytes = 64
)

const (
	defaultFeatureTableName  = "feature_flag_evaluations"
	defaultTrackingTableName = "tracking_events"
	defaultUsageTableName    = "flag_usage"

	featureEventType  = "feature"
	trackingEventType = "tracking"
	usageEventType    = "usage"

	// maxStatementBytes bounds the size of a single INSERT (SQL text + parameters).
	// The Redshift Data API rejects statements larger than 200KB, we keep a safe margin.
	maxStatementBytes = 100 * 1024
	// maxRowsPerStatement bounds the number of rows (and parameters) of a single INSERT.
	maxRowsPerStatement = 500
	// maxBatchParamBytes bounds the parameters of a BatchExecuteStatement call: they are shared by all
	// its statements and the Data API rejects more than 200KB of them ("Parameter size exceeds 200 kB").
	// They are measured JSON-encoded, as sent on the wire, with a safe margin.
	maxBatchParamBytes = 180 * 1024
	// paramOverheadBytes is the JSON envelope of a parameter: {"name":,"value":},.
	paramOverheadBytes = 20
	// maxSuperBytes is the maximum size of a JSON value: it is sent as a VARCHAR parameter to JSON_PARSE,
	// and a Redshift VARCHAR cannot be longer than 65535 bytes.
	maxSuperBytes = 65535
	// paramIndexUpperBound is used to compute an upper bound of the size of a row,
	// whatever the index of its parameters in the batch.
	paramIndexUpperBound = 9999999

	defaultPollInterval = 500 * time.Millisecond
	// defaultStatementTimeout bounds the time spent waiting for a transaction.
	defaultStatementTimeout = 5 * time.Minute
	// describeWaitSeconds makes DescribeStatement wait (long polling) for the statement to complete.
	describeWaitSeconds = 10
	// defaultCancelTimeout bounds the time spent cancelling a statement that did not finish in time.
	defaultCancelTimeout = 10 * time.Second
)

const (
	textColumn columnType = iota
	bigintColumn
	booleanColumn
	superColumn
)

const (
	sqlTypeBigint  = "BIGINT"
	sqlTypeBoolean = "BOOLEAN"
	sqlTypeSuper   = "SUPER"
)

var errRedshiftExporter = errors.New("redshift exporter")

var (
	errRedshiftExporterInvalidTable = errors.New("redshift exporter: invalid table name")
	errRedshiftExporterDatabaseIs   = errors.New("redshift exporter: Database is required")
	errRedshiftExporterOneOf        = errors.New(
		"redshift exporter: one of ClusterIdentifier or WorkgroupName is required",
	)
	errRedshiftExporterClusterIdentifierAnd = errors.New(
		"redshift exporter: ClusterIdentifier and WorkgroupName are mutually exclusive",
	)
	errRedshiftExporterReceivedMixed = errors.New("redshift exporter received mixed event types")
)

// tableNameRegex accepts an unquoted Redshift identifier, optionally prefixed by a schema.
// The table name cannot be sent as a parameter, so we validate it before using it in the SQL.
var tableNameRegex = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_$]*(\.[A-Za-z_][A-Za-z0-9_$]*)?$`)

var _ exporter.Exporter = &Exporter{}

// errDescribeFailed tells the poller that a describe failed: the next one comes at the next tick.
var errDescribeFailed = errors.New("redshift exporter: describe statement failed")

type columnType int

type column struct {
	name    string
	sqlType string
	kind    columnType
	// maxBytes is the size of a text column, VARCHAR lengths are in bytes.
	maxBytes int
}

// Exporter inserts events in an AWS Redshift table using the Redshift Data API.
type Exporter struct {
	// client is the Redshift Data API client, built from AwsConfig by the first export.
	client *redshiftdata.Client
	// AwsConfig is the AWS SDK configuration used to call the Redshift Data API.
	// If nil, the default AWS configuration is loaded.
	AwsConfig *aws.Config
	// SecretArn is the ARN of an AWS Secrets Manager secret containing the database credentials.
	SecretArn string
	// ClusterIdentifier is the identifier of a provisioned Redshift cluster.
	// Set either ClusterIdentifier or WorkgroupName.
	ClusterIdentifier string
	// TableName is the table receiving events for this exporter instance, it can be prefixed by a schema.
	// Default: feature_flag_evaluations for feature events, tracking_events for tracking events, flag_usage for usage
	// records.
	TableName string
	// DBUser is the database user, used with ClusterIdentifier to get temporary credentials.
	// If DBUser and SecretArn are empty, the database user is derived from the IAM identity.
	DBUser string
	// Database is the name of the database receiving the events.
	Database string
	// WorkgroupName is the name or ARN of a Redshift Serverless workgroup.
	// Set either ClusterIdentifier or WorkgroupName.
	WorkgroupName string
	migrated      map[string]struct{}
	// RedshiftOptions is a list of functional options to configure the Redshift Data API client (for example its
	// tracer provider).
	RedshiftOptions []func(*redshiftdata.Options)
	// PollInterval is the pause between two checks of a running statement.
	// Default: 500ms.
	PollInterval time.Duration
	// StatementTimeout bounds the time spent waiting for one transaction; the transaction is cancelled when it
	// is exceeded. Each BatchExecuteStatement call has its own timeout.
	// Default: 5 minutes.
	StatementTimeout time.Duration
	// CancelTimeout bounds the time spent cancelling a transaction that did not finish in time.
	// Default: 10 seconds.
	CancelTimeout time.Duration
	// initMu guards the initialisation, which is retried by the next call until it has succeeded.
	initMu       sync.Mutex
	migrateMutex sync.Mutex
	initDone     bool
	// AutoMigrate creates the table with the expected schema if it does not exist.
	AutoMigrate bool
}

// row is a row ready to be inserted, values are in the order of the table columns.
type row struct {
	key    string
	values []string
	// size is an upper bound of the size of the row in an INSERT (SQL + parameters).
	size int
	// textSize is the size of the SQL text of the row in an INSERT, without the values of its parameters.
	textSize int
	// paramSize is the JSON-encoded size of the row parameters.
	paramSize int
}

// chunk is a group of rows inserted by a single INSERT statement.
type chunk struct {
	rows []row
	// size is an upper bound of the size of the statement (SQL + parameters).
	size int
	// textSize is an upper bound of the size of the SQL text of the statement: what the builder writes.
	textSize int
	// paramSize is the JSON-encoded size of the statement parameters.
	paramSize int
}

type batch struct {
	sqls   []string
	params []types.SqlParameter
}

// IsValidTableName returns true if the name can be used as TableName.
// An empty name is valid, the default table name is used in that case.
func IsValidTableName(name string) bool {
	return name == "" || tableNameRegex.MatchString(name)
}

func creationDateColumn() column {
	return column{name: "creation_date", sqlType: sqlTypeBigint, kind: bigintColumn}
}

func textCol(name string, maxBytes int) column {
	return column{name: name, sqlType: fmt.Sprintf("VARCHAR(%d)", maxBytes), kind: textColumn, maxBytes: maxBytes}
}

func featureEventColumns() []column {
	return []column{
		textCol("kind", maxKindBytes),
		textCol("context_kind", maxKindBytes),
		textCol("user_key", maxUserKeyBytes),
		creationDateColumn(),
		textCol("key", maxKeyBytes),
		textCol("variation", maxKeyBytes),
		{name: "value", sqlType: sqlTypeSuper, kind: superColumn},
		{name: "default", sqlType: sqlTypeBoolean, kind: booleanColumn},
		textCol("version", maxShortTextBytes),
		textCol("source", maxShortTextBytes),
		{name: "metadata", sqlType: sqlTypeSuper, kind: superColumn},
	}
}

func trackingEventColumns() []column {
	return []column{
		textCol("kind", maxKindBytes),
		textCol("context_kind", maxKindBytes),
		textCol("user_key", maxUserKeyBytes),
		creationDateColumn(),
		textCol("key", maxKeyBytes),
		{name: "tracking_details", sqlType: sqlTypeSuper, kind: superColumn},
		{name: "evaluation_context", sqlType: sqlTypeSuper, kind: superColumn},
	}
}

func usageEventColumns() []column {
	return []column{
		textCol("kind", maxKindBytes),
		textCol("flag_set", maxUserKeyBytes),
		textCol("key", maxKeyBytes),
		{name: "count", sqlType: sqlTypeBigint, kind: bigintColumn},
		textCol("last_used", maxKindBytes),
		textCol("window_start", maxKindBytes),
		textCol("window_end", maxKindBytes),
		creationDateColumn(),
	}
}

// Export inserts the events in the configured Redshift table.
// Each group of INSERT statements (one BatchExecuteStatement call) runs in a single transaction.
func (e *Exporter) Export(
	ctx context.Context,
	events []exporter.ExportableEvent,
) error {
	logger := logctx.From(ctx)

	rows, eventType, err := buildRows(ctx, events)
	if err != nil {
		return err
	}

	if len(rows) == 0 {
		return nil
	}

	validateErr := e.validate()
	if validateErr != nil {
		return validateErr
	}

	table, columns := e.tableName(eventType), columnsForEventType(eventType)
	if !IsValidTableName(table) {
		return fmt.Errorf("%w %q", errRedshiftExporterInvalidTable, table)
	}

	rows, skippedKeys := prepareRows(columns, rows, len(insertPrefix(table, columns)))
	if len(skippedKeys) > 0 {
		logger.WarnContext(ctx, "redshift exporter: events skipped because they are too large for Redshift",
			slog.Int("count", len(skippedKeys)), slog.Any("keys", uniqueKeys(skippedKeys)))
		exporter.ReportSkipped(ctx, len(skippedKeys))
	}

	if len(rows) == 0 {
		return nil
	}

	initClientErr := e.initClient(ctx)
	if initClientErr != nil {
		return initClientErr
	}

	migrateErr := e.migrate(ctx, table, columns)
	if migrateErr != nil {
		return migrateErr
	}

	for _, b := range buildBatches(table, columns, rows) {
		runErr := e.run(ctx, b.sqls, b.params)
		if runErr != nil {
			// The table may have been dropped externally; allow AutoMigrate to recreate it on the next export.
			e.forgetTable(table)

			return runErr
		}
	}

	return nil
}

// IsBulk returns true because events are inserted in batches.
func (*Exporter) IsBulk() bool {
	return true
}

func (e *Exporter) validate() error {
	if e.Database == "" {
		return errRedshiftExporterDatabaseIs
	}

	if e.ClusterIdentifier == "" && e.WorkgroupName == "" {
		return errRedshiftExporterOneOf
	}

	if e.ClusterIdentifier != "" && e.WorkgroupName != "" {
		return errRedshiftExporterClusterIdentifierAnd
	}

	return nil
}

func (e *Exporter) tableName(eventType string) string {
	if e.TableName != "" {
		return e.TableName
	}

	switch eventType {
	case trackingEventType:
		return defaultTrackingTableName
	case usageEventType:
		return defaultUsageTableName
	}

	return defaultFeatureTableName
}

func (e *Exporter) initClient(ctx context.Context) error {
	e.initMu.Lock()
	defer e.initMu.Unlock()

	if e.initDone {
		return nil
	}

	if e.client == nil {
		if e.AwsConfig == nil {
			cfg, err := config.LoadDefaultConfig(ctx)
			if err != nil {
				return fmt.Errorf("redshift exporter: impossible to load AWS config: %w", err)
			}

			e.AwsConfig = &cfg
		}

		e.client = redshiftdata.NewFromConfig(*e.AwsConfig, e.RedshiftOptions...)
	}

	e.initDone = true

	return nil
}

// migrate creates table if AutoMigrate is enabled. It tracks each table independently and releases migrateMutex
// while Redshift executes DDL so concurrent flushes do not stall on a long-running statement poll.
func (e *Exporter) migrate(ctx context.Context, table string, columns []column) error {
	if !e.AutoMigrate {
		return nil
	}

	e.migrateMutex.Lock()
	_, done := e.migrated[table]
	e.migrateMutex.Unlock()

	if done {
		return nil
	}

	definitions := make([]string, 0, len(columns))
	for _, c := range columns {
		definitions = append(definitions, quoteIdentifier(c.name)+" "+c.sqlType)
	}

	sql := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (%s)", quoteTableName(table), strings.Join(definitions, ", "))

	err := e.run(ctx, []string{sql}, nil)
	if err != nil {
		return err
	}

	e.migrateMutex.Lock()
	if e.migrated == nil {
		e.migrated = make(map[string]struct{})
	}

	e.migrated[table] = struct{}{}
	e.migrateMutex.Unlock()

	return nil
}

func (e *Exporter) forgetTable(table string) {
	e.migrateMutex.Lock()
	delete(e.migrated, table)
	e.migrateMutex.Unlock()
}

// run executes the statements in a single transaction and waits for their completion,
// the Redshift Data API being asynchronous. The transaction is cancelled if it does not
// complete before the statement timeout.
func (e *Exporter) run(ctx context.Context, sqls []string, params []types.SqlParameter) error {
	timeout := e.StatementTimeout
	if timeout <= 0 {
		timeout = defaultStatementTimeout
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	input := &redshiftdata.BatchExecuteStatementInput{
		Database:      aws.String(e.Database),
		Sqls:          sqls,
		Parameters:    params,
		ExecutionMode: types.ExecutionModeTransaction,
	}
	if e.ClusterIdentifier != "" {
		input.ClusterIdentifier = aws.String(e.ClusterIdentifier)
	}

	if e.WorkgroupName != "" {
		input.WorkgroupName = aws.String(e.WorkgroupName)
	}

	if e.DBUser != "" {
		input.DbUser = aws.String(e.DBUser)
	}

	if e.SecretArn != "" {
		input.SecretArn = aws.String(e.SecretArn)
	}

	output, err := e.client.BatchExecuteStatement(ctx, input)
	if err != nil {
		return fmt.Errorf("redshift exporter: execute statement: %w", err)
	}

	return e.waitForStatement(ctx, output.Id)
}

// waitForStatement polls the statement until it completes. DescribeStatement errors are
// retried until the context is done, the statement is then cancelled. API errors that a new
// attempt will not fix (e.g. AccessDeniedException, ValidationException) are returned immediately.
func (e *Exporter) waitForStatement(ctx context.Context, id *string) error {
	var (
		lastErr error
		result  error
	)

	runErr := e.pollStatement(ctx, func(ctx context.Context) error {
		output, err := e.client.DescribeStatement(ctx, &redshiftdata.DescribeStatementInput{
			Id:              id,
			WaitTimeSeconds: aws.Int32(describeWaitSeconds),
		})
		if err != nil {
			if isPermanentAPIError(err) {
				result = fmt.Errorf("redshift exporter: describe statement %s: %w", aws.ToString(id), err)

				return poller.ErrStop
			}

			lastErr = err

			return errDescribeFailed
		}

		done, statementResultErr := statementResult(id, output)
		if done {
			result = statementResultErr

			return poller.ErrStop
		}

		return nil
	})
	if runErr != nil {
		return e.cancelStatement(ctx, id, lastErr)
	}

	return result
}

// pollStatement calls describe at once and then on each tick of a fixed-rate ticker (the interval counts from the start
// of a call, not from its end: a describe is a long poll), until describe returns [poller.ErrStop] (it returns nil) or
// ctx is done (it returns the cause).
func (e *Exporter) pollStatement(ctx context.Context, describe func(ctx context.Context) error) error {
	ticks, stop := poller.NewTicker(e.interval())
	defer stop()

	err := poller.Run(ctx, &poller.Config{Ticks: ticks, Immediate: true}, describe)
	if err != nil {
		return fmt.Errorf("redshift exporter: poll statement: %w", err)
	}

	return nil
}

// cancelStatement cancels a statement that did not complete before the context was done.
// The cancellation is asynchronous, the statement is polled until it completes: it returns nil
// if the statement finished in the meantime.
func (e *Exporter) cancelStatement(ctx context.Context, id *string, lastErr error) error {
	timeout := e.CancelTimeout
	if timeout <= 0 {
		timeout = defaultCancelTimeout
	}

	cancelCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()

	_, cancelErr := e.client.CancelStatement(cancelCtx, &redshiftdata.CancelStatementInput{Id: id})
	if e.finishedAfterCancel(cancelCtx, id) {
		return nil
	}

	errs := []error{fmt.Errorf("redshift exporter: statement %s did not complete: %w", aws.ToString(id), ctx.Err())}
	if lastErr != nil && !errors.Is(lastErr, ctx.Err()) {
		errs = append(errs, fmt.Errorf("last describe statement error: %w", lastErr))
	}

	if cancelErr != nil {
		errs = append(errs, fmt.Errorf("cancel statement: %w", cancelErr))
	}

	return errors.Join(errs...)
}

// finishedAfterCancel polls a cancelled statement until it completes and reports if it finished.
func (e *Exporter) finishedAfterCancel(ctx context.Context, id *string) bool {
	finished := false

	//nolint:errcheck // poll failure leaves finished false; caller handles cancel outcome
	_ = e.pollStatement(ctx, func(ctx context.Context) error {
		output, err := e.client.DescribeStatement(ctx, &redshiftdata.DescribeStatementInput{Id: id})
		if err != nil {
			return errDescribeFailed
		}

		//nolint:errcheck // optional extraction; zero value indicates absent or non-matching type
		if done, _ := statementResult(id, output); done {
			finished = output.Status == types.StatusStringFinished

			return poller.ErrStop
		}

		return nil
	})

	return finished
}

// isPermanentAPIError reports if err is an AWS API error that a new attempt will not fix.
// Server errors and the errors the SDK considers retryable (throttling, 5xx, ...) are kept
// retryable. We do not only check for client faults: errors that are not modeled by the
// Redshift Data API, such as AccessDeniedException, have an unknown fault.
func isPermanentAPIError(err error) bool {
	apiErr, ok := errors.AsType[smithy.APIError](err)
	if !ok || apiErr.ErrorFault() == smithy.FaultServer {
		return false
	}

	return retry.IsErrorRetryables(retry.DefaultRetryables).IsErrorRetryable(err) != aws.TrueTernary
}

func (e *Exporter) interval() time.Duration {
	if e.PollInterval <= 0 {
		return defaultPollInterval
	}

	return e.PollInterval
}

// statementResult reports if the statement is completed and its error if it did not succeed.
func statementResult(id *string, output *redshiftdata.DescribeStatementOutput) (bool, error) {
	if output.Status == types.StatusStringFinished {
		return true, nil
	}

	if output.Status == types.StatusStringFailed || output.Status == types.StatusStringAborted {
		stmtErr := fmt.Errorf("%w: statement %s %s", errRedshiftExporter, aws.ToString(id), output.Status)
		if detail := statementError(output); detail != "" {
			stmtErr = fmt.Errorf("%w: %s", stmtErr, detail)
		}

		return true, stmtErr
	}

	return false, nil
}

// statementError returns the error of a statement, or the one of the sub-statement that failed.
func statementError(output *redshiftdata.DescribeStatementOutput) string {
	if aws.ToString(output.Error) != "" {
		return aws.ToString(output.Error)
	}

	for _, sub := range output.SubStatements {
		if aws.ToString(sub.Error) != "" {
			return aws.ToString(sub.Error)
		}
	}

	return ""
}

// buildRows converts the events into rows and reports the event type of the batch.
// Events this exporter does not handle are skipped. Events that cannot be converted to JSON
// (e.g. a NaN value) are skipped with a warning: a failed export is retried with the same
// events, so a single invalid event would block the exporter forever.
func buildRows(ctx context.Context, events []exporter.ExportableEvent) ([]row, string, error) {
	logger := logctx.From(ctx)

	rows := make([]row, 0, len(events))
	eventType := ""

	var (
		skippedKeys []string
		firstErr    error
	)

	for _, event := range events {
		var (
			values  []string
			rowType string
			err     error
		)

		switch evt := event.(type) {
		case *exporter.FeatureEvent:
			values, err = featureEventRow(evt)
			rowType = featureEventType
		case *exporter.TrackingEvent:
			values, err = trackingEventRow(evt)
			rowType = trackingEventType
		case *exporter.UsageEvent:
			values = usageEventRow(evt)
			rowType = usageEventType
		default:
			continue
		}

		if eventType == "" {
			eventType = rowType
		}

		if eventType != rowType {
			return nil, "", errRedshiftExporterReceivedMixed
		}

		if err != nil {
			skippedKeys = append(skippedKeys, event.GetKey())

			if firstErr == nil {
				firstErr = err
			}

			continue
		}

		rows = append(rows, row{key: event.GetKey(), values: values})
	}

	if len(skippedKeys) > 0 {
		logger.WarnContext(ctx, "redshift exporter: events skipped because they cannot be converted to JSON",
			slog.Int("count", len(skippedKeys)), slog.Any("keys", uniqueKeys(skippedKeys)),
			slogkit.Err(firstErr))
		exporter.ReportSkipped(ctx, len(skippedKeys))
	}

	return rows, eventType, nil
}

func columnsForEventType(eventType string) []column {
	switch eventType {
	case trackingEventType:
		return trackingEventColumns()
	case usageEventType:
		return usageEventColumns()
	}

	return featureEventColumns()
}

func featureEventRow(event *exporter.FeatureEvent) ([]string, error) {
	value, err := json.Marshal(event.Value, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("marshal feature event value: %w", err)
	}

	metadata, err := json.Marshal(event.Metadata, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("marshal feature event metadata: %w", err)
	}

	return []string{
		event.Kind,
		event.ContextKind,
		event.UserKey,
		strconv.FormatInt(event.CreationDate, 10),
		event.Key,
		event.Variation,
		string(value),
		strconv.FormatBool(event.Default),
		event.Version,
		event.Source,
		string(metadata),
	}, nil
}

func usageEventRow(event *exporter.UsageEvent) []string {
	return []string{
		event.Kind,
		event.FlagSet,
		event.Key,
		strconv.FormatInt(event.Count, 10),
		event.LastUsed,
		event.WindowStart,
		event.WindowEnd,
		strconv.FormatInt(event.CreationDate, 10),
	}
}

func trackingEventRow(event *exporter.TrackingEvent) ([]string, error) {
	trackingDetails, err := json.Marshal(event.TrackingDetails, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("marshal tracking details: %w", err)
	}

	evaluationContext, err := json.Marshal(event.EvaluationContext, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("marshal evaluation context: %w", err)
	}

	return []string{
		event.Kind,
		event.ContextKind,
		event.UserKey,
		strconv.FormatInt(event.CreationDate, 10),
		event.Key,
		string(trackingDetails),
		string(evaluationContext),
	}, nil
}

// prepareRows truncates the text values to the size of their column and skips the rows that
// Redshift would reject: a failed export is retried with the same events, so a single invalid
// row would block the exporter forever. It returns the kept rows and the keys of the skipped ones.
func prepareRows(columns []column, rows []row, prefixSize int) ([]row, []string) {
	kept := make([]row, 0, len(rows))

	var skippedKeys []string

	for _, r := range rows {
		tooLarge := false

		for i, c := range columns {
			switch c.kind {
			case textColumn:
				r.values[i] = truncateUTF8(r.values[i], c.maxBytes)
			case superColumn:
				tooLarge = tooLarge || len(r.values[i]) > maxSuperBytes
			case bigintColumn, booleanColumn:
				// fixed-size values: nothing to truncate or to check
			}
		}

		r.size, r.textSize, r.paramSize = rowCost(columns, r.values)
		if tooLarge || prefixSize+r.size > maxStatementBytes || r.paramSize > maxBatchParamBytes {
			skippedKeys = append(skippedKeys, r.key)

			continue
		}

		kept = append(kept, r)
	}

	return kept, skippedKeys
}

// truncateUTF8 makes the value valid UTF-8 and truncates it to maxBytes without
// splitting a multibyte character. NUL bytes are replaced too: Redshift silently
// truncates a VARCHAR value at the first one.
func truncateUTF8(value string, maxBytes int) string {
	value = strings.ReplaceAll(strings.ToValidUTF8(value, "\uFFFD"), "\x00", "\uFFFD")
	if len(value) <= maxBytes {
		return value
	}

	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(value[cut]) {
		cut--
	}

	return value[:cut]
}

func uniqueKeys(keys []string) []string {
	seen := make(map[string]struct{}, len(keys))

	unique := make([]string, 0, len(keys))
	for _, k := range keys {
		if _, ok := seen[k]; !ok {
			seen[k] = struct{}{}
			unique = append(unique, k)
		}
	}

	return unique
}

func insertPrefix(table string, columns []column) string {
	quoted := make([]string, 0, len(columns))
	for _, c := range columns {
		quoted = append(quoted, quoteIdentifier(c.name))
	}

	return fmt.Sprintf("INSERT INTO %s (%s) VALUES ", quoteTableName(table), strings.Join(quoted, ", "))
}

// buildBatches builds multi-rows INSERT statements and groups them in batches of up to maxBatchParamBytes of
// parameters. Parameters are shared by all the statements of a batch, so they are numbered across the whole batch.
// The Data API also limits a batch to 40 statements and 1 MB. The parameter bound keeps a batch far under both: a
// full statement (500 rows, or 100 KB of text) holds at least tens of KB of parameters, at most a few statements
// fit in 180 KB, and a statement is no larger than its parameters plus their placeholders. The tests assert
// both limits on every batch they send.
func buildBatches(table string, columns []column, rows []row) []batch {
	prefix := insertPrefix(table, columns)

	var (
		batches []batch
		b       batch
	)

	batchParamBytes := 0
	for _, rowChunk := range chunkRows(rows, len(prefix)) {
		if len(b.sqls) > 0 && batchParamBytes+rowChunk.paramSize > maxBatchParamBytes {
			batches = append(batches, b)
			b, batchParamBytes = batch{}, 0
		}

		var sql strings.Builder

		// the text of the statement is no larger than the text of its chunk; the values of the parameters are not in it
		sql.Grow(rowChunk.textSize)

		_, _ = sql.WriteString(prefix)

		for i, r := range rowChunk.rows {
			if i > 0 {
				_, _ = sql.WriteString(", ")
			}

			b.params = writeRow(&sql, b.params, columns, r.values)
		}

		b.sqls = append(b.sqls, sql.String())
		batchParamBytes += rowChunk.paramSize
	}

	if len(b.sqls) > 0 {
		batches = append(batches, b)
	}

	return batches
}

// chunkRows splits the rows to stay under the Redshift Data API limits for a single statement.
func chunkRows(rows []row, prefixSize int) []chunk {
	var chunks []chunk

	start, size, textSize, paramSize := 0, prefixSize, prefixSize, 0
	for i, r := range rows {
		nbRows := i - start
		if nbRows > 0 && (nbRows == maxRowsPerStatement || size+len(", ")+r.size > maxStatementBytes ||
			paramSize+r.paramSize > maxBatchParamBytes) {
			chunks = append(chunks, chunk{rows: rows[start:i], size: size, textSize: textSize, paramSize: paramSize})
			start, size, textSize, paramSize = i, prefixSize, prefixSize, 0
		}

		if i > start {
			size += len(", ")
			textSize += len(", ")
		}

		size += r.size
		textSize += r.textSize
		paramSize += r.paramSize
	}

	if start < len(rows) {
		chunks = append(chunks, chunk{rows: rows[start:], size: size, textSize: textSize, paramSize: paramSize})
	}

	return chunks
}

// rowCost returns what writeRow and paramsSize would return for the row with the parameters numbered from
// paramIndexUpperBound: its size (SQL fragment + parameters names and values), the size of its SQL text alone and the
// JSON-encoded size of its parameters, without building either.
func rowCost(columns []column, values []string) (int, int, int) {
	var (
		params  []string
		sqlSize = len("(") + len(")")
		names   int
	)

	for i, col := range columns {
		if i > 0 {
			sqlSize += len(", ")
		}

		value := values[i]

		switch {
		case col.kind == bigintColumn:
			sqlSize += len(value)
		case col.kind == booleanColumn:
			sqlSize += len(booleanLiteral(value))
		case value == "":
			sqlSize += len("''")
		default:
			nameSize := len("p") + len(strconv.Itoa(paramIndexUpperBound+len(params)))
			names += nameSize
			sqlSize += len(":") + nameSize

			if col.kind == superColumn {
				sqlSize += len("JSON_PARSE()")
			}

			params = append(params, value)
		}
	}

	// the SQL text holds the placeholders with their names (counted in sqlSize), not the values
	textSize := sqlSize
	size := sqlSize + names
	// one encoder for the values of the row: the names are plain ASCII, which JSON writes between two quotes
	enc := smithyjson.NewEncoder()

	for _, value := range params {
		size += len(value)

		enc.Value.String(value)
	}

	paramSize := names + len(`""`)*len(params) + len(enc.Bytes()) + paramOverheadBytes*len(params)

	return size, textSize, paramSize
}

// writeRow writes the "(...)" SQL fragment of a row into sql and appends its parameters to params, numbered from the
// length of params; it returns the parameters.
func writeRow(
	sql *strings.Builder, params []types.SqlParameter, columns []column, values []string,
) []types.SqlParameter {
	_ = sql.WriteByte('(')

	for i, col := range columns {
		if i > 0 {
			_, _ = sql.WriteString(", ")
		}

		value := values[i]

		switch {
		case col.kind == bigintColumn:
			// The value has been formatted from an int64 by strconv, it is safe to inline.
			_, _ = sql.WriteString(value)
		case col.kind == booleanColumn:
			_, _ = sql.WriteString(booleanLiteral(value))
		case value == "":
			// The Redshift Data API rejects empty parameter values, we use an empty literal instead.
			_, _ = sql.WriteString("''")
		default:
			name := "p" + strconv.Itoa(len(params))
			params = append(params, types.SqlParameter{Name: aws.String(name), Value: aws.String(value)})

			if col.kind == superColumn {
				_, _ = sql.WriteString("JSON_PARSE(:")
				_, _ = sql.WriteString(name)
				_ = sql.WriteByte(')')

				continue
			}

			_ = sql.WriteByte(':')
			_, _ = sql.WriteString(name)
		}
	}

	_ = sql.WriteByte(')')

	return params
}

func booleanLiteral(value string) string {
	if value == strconv.FormatBool(true) {
		return "TRUE"
	}

	return "FALSE"
}

// quoteIdentifier quotes a column name, some of them (e.g. "default") are reserved words.
func quoteIdentifier(name string) string {
	return `"` + name + `"`
}

// quoteTableName quotes each component of a validated, optionally schema-qualified name.
func quoteTableName(name string) string {
	parts := strings.Split(name, ".")
	for i, part := range parts {
		parts[i] = quoteIdentifier(part)
	}

	return strings.Join(parts, ".")
}
