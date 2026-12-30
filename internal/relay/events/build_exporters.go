package events

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/redshiftdata"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"google.golang.org/api/option"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/azureexporter"
	"github.com/blackbirdworks/semaphore/exporter/bigqueryexporter"
	"github.com/blackbirdworks/semaphore/exporter/fileexporter"
	"github.com/blackbirdworks/semaphore/exporter/gcstorageexporter"
	"github.com/blackbirdworks/semaphore/exporter/kafkaexporter"
	"github.com/blackbirdworks/semaphore/exporter/kinesisexporter"
	"github.com/blackbirdworks/semaphore/exporter/logsexporter"
	"github.com/blackbirdworks/semaphore/exporter/opentelemetryexporter"
	"github.com/blackbirdworks/semaphore/exporter/pubsubexporterv2"
	"github.com/blackbirdworks/semaphore/exporter/redshiftexporter"
	"github.com/blackbirdworks/semaphore/exporter/s3exporterv2"
	"github.com/blackbirdworks/semaphore/exporter/sqsexporter"
	"github.com/blackbirdworks/semaphore/exporter/webhookexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/pkgs/googlecreds"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
)

// The types of events an exporter takes (the eventType of its entry).
const (
	// EventTypeFeature is the type of the events of the evaluations, the default.
	EventTypeFeature = "feature"
	// EventTypeTracking is the type of the events a provider tracks (OpenFeature Tracking API).
	EventTypeTracking = "tracking"
	// EventTypeUsage is the type of the aggregated usage records of the flags: one record per flag used in a window,
	// see [exporter.UsageEvent].
	EventTypeUsage = "usage"
)

// Defaults of the exporters. They are the ones of version 1, a test checks them against it.
const (
	defaultFormat    = "JSON"
	defaultLogFormat = "[{{ .FormattedDate}}] user=\"{{ .UserKey}}\", flag=\"{{ .Key}}\", value=\"{{ .Value}}\""
	defaultFileName  = "flag-variation-{{ .Hostname}}-{{ .Timestamp}}.{{ .Format}}"
	defaultCSV       = "{{ .Kind}};{{ .ContextKind}};{{ .UserKey}};{{ .CreationDate}};{{ .Key}};" +
		"{{ .Variation}};{{ .Value}};{{ .Default}};{{ .Source}}\n"
	defaultParquetCodec = "SNAPPY"

	// The defaults of a tracking exporter: the fields a tracking event has. Upstream GO Feature Flag has no tracking
	// default (its default CSV template reads the feature fields and fails on a tracking event); these keep the
	// leading fields of the feature defaults.
	defaultTrackingLogFormat = exporter.DefaultTrackingLogFormat
	defaultTrackingCSV       = exporter.DefaultTrackingCsvTemplate

	// The defaults of a usage exporter: the fields a usage record has.
	defaultUsageLogFormat = exporter.DefaultUsageLogFormat
	defaultUsageCSV       = exporter.DefaultUsageCsvTemplate
	defaultUsageFileName  = exporter.DefaultUsageFilenameTemplate
)

// builtExporter is the exporter a builder made: a struct, so that the builders return a concrete type.
type builtExporter struct {
	exporter.Exporter

	// closer releases what the exporter holds, nil when it holds nothing: the exporters of Kafka, Pub/Sub and BigQuery
	// have a client.
	closer io.Closer
	// usage is how to read the counters back, set for an exporter that writes them to a store.
	usage *UsageSource
	// readOnly tells whether the destination is read-only now; nil for an exporter that cannot tell.
	readOnly ReadOnlyFunc
	// usageLost tells the usage increments that the exporter lost for good; nil for an exporter that cannot tell.
	usageLost LostFunc
	// check is the startup check of the connection of the exporter; nil when the kind has none.
	check *Check
	// readCheck is the startup check of the readConnection of a usage exporter; nil when it has none of its own.
	readCheck *Check
}

// LostFunc tells the usage increments that an exporter lost for good since it was built.
type LostFunc func() int64

// ReadOnlyFunc tells whether the destination of an exporter is read-only now. A builder that makes an exporter with
// this state returns it with the exporter (the port of the exporter does not carry it).
type ReadOnlyFunc func() bool

// ExporterDef is an exporter built from its spec, not started yet.
type ExporterDef struct {
	// Inner is the engine exporter, without the wrapper that counts what it exports. It is sealed: it holds the
	// secrets of the entry in clear.
	Inner secret.Of[exporter.Exporter]
	// Closer releases what the exporter holds (a client); the dispatcher calls it once, after the manager stopped. Nil
	// for an exporter that holds nothing.
	Closer io.Closer
	// built are the secret values the definition was built from.
	built *secretValues
	// Name is the name of the entry in the exporters section.
	Name string
	// Kind is the kind of the exporter.
	Kind string
	// EventType is the type of the events the exporter takes: [EventTypeFeature] (also when empty),
	// [EventTypeTracking] or [EventTypeUsage].
	EventType string
	// Identity changes when the settings of the exporter or the connection it uses change. It holds nothing of the
	// secrets: a definition the builder made keeps them apart. A reload keeps an exporter whose identity and secrets
	// did not change.
	Identity string
	// Config is what [exporter.NewManager] takes. Its Exporter counts what is exported.
	Config exporter.Config
	// Usage is how to read back what the exporter writes; nil for an exporter that has no store.
	Usage *UsageSource
	// ReadOnly tells whether the destination is read-only now (status and metric `readOnly`); nil for an exporter
	// kind that cannot tell.
	ReadOnly ReadOnlyFunc
	// UsageLost tells the usage increments that the exporter lost for good (status `usageLost` and the metric
	// `semaphore_exporter_usage_lost_total`); nil for an exporter kind that cannot tell.
	UsageLost LostFunc
	// Check is the startup check of the connection of the exporter; nil for a kind that has none.
	Check *Check
	// ReadCheck is the startup check of the connection the usage routes read through, when it is not the one of the
	// exporter; nil otherwise.
	ReadCheck *Check
	// Pipeline is the behaviour of the queue of the exporter. The zero value keeps the behaviour of a definition
	// that has none.
	Pipeline Pipeline
}

// ExporterDefParams is what [NewExporterDef] builds a definition from.
type ExporterDefParams struct {
	// Exporter is the engine exporter to wrap.
	Exporter exporter.Exporter
	// Closer is what the definition closes once its manager stopped (nil when the exporter holds no client).
	Closer io.Closer
	// Name, Kind and Identity name the exporter in the configuration, the kind of its backend, and the identity that a
	// reload compares (with the secret values, for a definition of the builder).
	Name, Kind, Identity string
	// Secrets are the values that are hidden from the errors of the exporter.
	Secrets []string
	// Config is the configuration of the manager of the exporter; its Exporter is replaced by the wrapper.
	Config exporter.Config
}

// fileSettings are the settings the file based exporters share, with their defaults.
type fileSettings struct {
	format, filename, csvTemplate, codec string
}

type field struct{ name, value string }

// defaultCSVFor is the default CSV template of an exporter of that event type.
func defaultCSVFor(eventType string) string {
	switch eventType {
	case EventTypeTracking:
		return defaultTrackingCSV
	case EventTypeUsage:
		return defaultUsageCSV
	}

	return defaultCSV
}

// defaultFileNameFor is the default file name template of an exporter of that event type: usage files have their own
// prefix, so they never share a name pattern with feature files.
func defaultFileNameFor(eventType string) string {
	if eventType == EventTypeUsage {
		return defaultUsageFileName
	}

	return defaultFileName
}

// defaultLogFormatFor is the default log template of an exporter of that event type.
func defaultLogFormatFor(eventType string) string {
	switch eventType {
	case EventTypeTracking:
		return defaultTrackingLogFormat
	case EventTypeUsage:
		return defaultUsageLogFormat
	}

	return defaultLogFormat
}

// Exporters builds the exporters of the specs, sorted by name. It returns every failing entry, each as an
// [EntryError], and no exporter when one failed.
func (b Builder) Exporters(ctx context.Context, specs Specs) ([]ExporterDef, error) {
	names := slices.Sorted(maps.Keys(specs.Exporters))
	defs := make([]ExporterDef, 0, len(names))

	var errs []error

	for i, name := range names {
		def, err := b.exporter(
			ctx, name, new(specs.Exporters[name]), specs.Connections, specs.Hostname,
		)
		if err != nil {
			errs = append(errs, &EntryError{Resource: "exporters", Index: i, Name: name, Err: err})

			continue
		}

		defs = append(defs, def)
	}

	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}

	return defs, nil
}

// checkEventType checks the event type of an entry, and the templates that read the fields of its events.
func checkEventType(exp *bootstrap.Exporter) error {
	switch exp.EventType {
	case "", EventTypeFeature, EventTypeTracking:
	case EventTypeUsage:
		// the OpenTelemetry exporter makes one span of each evaluation: it has nothing to make of a count
		if exp.Kind == bootstrap.ExporterOTel {
			return fmt.Errorf("%w: eventType %q is not taken by the %s exporter",
				ErrUnsupportedEventType, exp.EventType, exp.Kind)
		}
	default:
		return fmt.Errorf("%w: eventType %q", ErrUnsupportedEventType, exp.EventType)
	}

	err := checkTemplate("csvTemplate", exp.CsvTemplate, exp.EventType)
	if err != nil {
		return err
	}

	return checkTemplate("logFormat", exp.LogFormat, exp.EventType)
}

// databaseExporter builds the usage exporters that write to a database: postgresql, mongodb and dynamodb.
func (b Builder) databaseExporter(
	ctx context.Context, id *identity, exp *bootstrap.Exporter, conns map[string]bootstrap.Connection,
) (builtExporter, error) {
	switch exp.Kind {
	case bootstrap.ExporterPostgreSQL:
		return b.postgresExporter(ctx, id, exp, conns)
	case bootstrap.ExporterMongoDB:
		return b.mongoExporter(id, exp, conns)
	case bootstrap.ExporterDynamoDB:
		return b.dynamoExporter(ctx, id, exp, conns)
	default:
		return builtExporter{}, fmt.Errorf("%w: %q", ErrUnknownKind, exp.Kind)
	}
}

func (b Builder) exporter(
	ctx context.Context, name string, exp *bootstrap.Exporter, conns map[string]bootstrap.Connection,
	hostname string,
) (ExporterDef, error) {
	err := checkEventType(exp)
	if err != nil {
		return ExporterDef{}, err
	}

	id, err := newIdentity(exp.Kind, *exp)
	if err != nil {
		return ExporterDef{}, err
	}

	id.hostname = hostname

	var built builtExporter

	switch exp.Kind {
	case bootstrap.ExporterS3, bootstrap.ExporterKinesis, bootstrap.ExporterSQS, bootstrap.ExporterRedshift:
		built, err = b.awsExporter(ctx, id, exp, conns)
	case bootstrap.ExporterGoogleStorage, bootstrap.ExporterPubSub, bootstrap.ExporterBigQuery,
		bootstrap.ExporterAzure, bootstrap.ExporterKafka:
		built, err = b.remoteExporter(id, exp)
	case bootstrap.ExporterValkey:
		built, err = b.valkeyExporter(id, exp, conns)
	case bootstrap.ExporterRedis:
		built, err = b.redisExporter(id, exp, conns)
	case bootstrap.ExporterPostgreSQL, bootstrap.ExporterMongoDB, bootstrap.ExporterDynamoDB:
		built, err = b.databaseExporter(ctx, id, exp, conns)
	case bootstrap.ExporterFile, bootstrap.ExporterWebhook, bootstrap.ExporterLog, bootstrap.ExporterOTel:
		built, err = b.localExporter(id, exp)
	default:
		return ExporterDef{}, fmt.Errorf("%w: %q", ErrUnknownKind, exp.Kind)
	}

	if err != nil {
		return ExporterDef{}, err
	}

	pipe := PipelineOf(exp)

	def := NewExporterDef(&ExporterDefParams{
		Name:     name,
		Kind:     exp.Kind,
		Identity: id.String(),
		Exporter: built.Exporter,
		Closer:   built.closer,
		Config: exporter.Config{
			Exporter:         nil,
			FlushInterval:    flushInterval(exp),
			MaxEventInMemory: maxEventInMemory(exp),
			MaxQueuedEvents:  0, // the default of the manager
			MaxBytes:         pipe.MaxBytes,
			MaxFlushBackoff:  0, // set by the dispatcher, with its clock
			RetryMaxElapsed:  pipe.Retry.MaxElapsed,
			Now:              nil,
		},
		Secrets: id.secrets,
	})
	def.Pipeline = pipe
	def.built = &id.compared

	if wrapper := def.wrapper(); wrapper != nil {
		wrapper.tracing, wrapper.exporterName, wrapper.kind = b.tracing(), name, exp.Kind
	}

	def.EventType = exp.EventType
	def.Usage = built.usage
	def.ReadOnly = built.readOnly
	def.UsageLost = built.usageLost
	nameOwnCheck(built.check, name, exp.Kind)

	def.Check = built.check
	def.ReadCheck = built.readCheck
	def.quietWhileChecking()

	return def, nil
}

// NewExporterDef wraps an engine exporter in a definition the dispatcher can run: the exporter of cfg is
// replaced by a wrapper that counts what it exports and hides the secrets from its errors: the error message of
// a failed export shows [bootstrap.RedactedValue] in place of each secret, in the forms it can take (raw, escaped
// for JSON, a query or a path, base64 in both alphabets, padded or not). A secret shorter than eight characters is
// not looked for. The builder uses it with the secrets of the entry; so does a caller with an exporter of its
// own. Two definitions of one name are the same exporter to a reload when they have the same identity and, for the ones
// the builder made, the same secret values.
//
// closer is what the definition closes once its manager stopped and flushed the exporter: the exporter itself when it
// holds a client (a producer, a connection), or nil when it holds none. The dispatcher does not look at the exporter
// to find out, so a caller whose exporter has a Close method passes it here, or the exporter is never closed.
func NewExporterDef(p *ExporterDefParams) ExporterDef {
	name, kind, identity := p.Name, p.Kind, p.Identity
	exp, closer, cfg, secrets := p.Exporter, p.Closer, p.Config, p.Secrets
	counter := &countingExporter{
		inner: exp, instance: &instanceStats{}, name: &nameStats{}, secrets: scrubForms(secrets),
	}
	cfg.Exporter = counter

	return ExporterDef{
		Name: name, Kind: kind, Identity: identity, Inner: secret.Seal(exp), Config: cfg, Closer: closer,
	}
}

// String implements [fmt.Stringer]: the name and the kind, never the exporter or its identity hash. A definition that
// is printed by value shows no secret either: the exporter it holds is [secret.Of].
func (d *ExporterDef) String() string {
	return fmt.Sprintf("ExporterDef{name=%s kind=%s}", d.Name, d.Kind)
}

// GoString implements [fmt.GoStringer].
func (d *ExporterDef) GoString() string { return d.String() }

// Format implements [fmt.Formatter] so that no verb prints the exporter or its configuration.
func (d *ExporterDef) Format(f fmt.State, _ rune) {
	//nolint:errcheck // fmt.State.Write errors cannot be returned from Format
	_, _ = f.Write([]byte(d.String()))
}

// LogValue implements [slog.LogValuer].
func (d *ExporterDef) LogValue() slog.Value {
	return slog.StringValue(d.String())
}

// sameBuild tells whether a reload can keep what was built from d for other.
func (d *ExporterDef) sameBuild(other *ExporterDef) bool {
	return d.Identity == other.Identity && d.built.equal(other.built)
}

// wrapper returns the counting wrapper that NewExporterDef put in the configuration. It is not a field: a field of the
// definition that holds the wrapper would print the secrets it scrubs when the definition is printed by value.
func (d *ExporterDef) wrapper() *countingExporter {
	//nolint:errcheck // optional extraction; zero value indicates absent or non-matching type
	wrapper, _ := d.Config.Exporter.(*countingExporter)

	return wrapper
}

func flushInterval(exp *bootstrap.Exporter) time.Duration {
	if exp.FlushInterval != nil && *exp.FlushInterval > 0 {
		return time.Duration(*exp.FlushInterval)
	}

	return bootstrap.DefaultFlushInterval
}

func maxEventInMemory(exp *bootstrap.Exporter) int64 {
	if exp.MaxEventInMemory != nil && *exp.MaxEventInMemory > 0 {
		return int64(*exp.MaxEventInMemory)
	}

	return bootstrap.DefaultMaxEvents
}

func newFileSettings(exp *bootstrap.Exporter) fileSettings {
	return fileSettings{
		format:      cmp.Or(exp.Format, defaultFormat),
		filename:    cmp.Or(exp.Filename, defaultFileNameFor(exp.EventType)),
		csvTemplate: cmp.Or(exp.CsvTemplate, defaultCSVFor(exp.EventType)),
		codec:       cmp.Or(exp.ParquetCompressionCodec, defaultParquetCodec),
	}
}

// firstMissing returns the error of the first required field that is empty.
func firstMissing(fields []field) error {
	for _, f := range fields {
		err := needField(f.name, f.value)
		if err != nil {
			return err
		}
	}

	return nil
}

func needField(field, value string) error {
	if value == "" {
		return settingsError(field, "is required")
	}

	return nil
}

// localExporter builds the exporters that need no remote credentials.
func (b Builder) localExporter(id *identity, exp *bootstrap.Exporter) (builtExporter, error) {
	switch exp.Kind {
	case bootstrap.ExporterFile:
		err := needField("outputDir", exp.OutputDir)
		if err != nil {
			return builtExporter{}, err
		}

		fs := newFileSettings(exp)

		return builtExporter{Exporter: &fileexporter.Exporter{
			Format: fs.format, OutputDir: exp.OutputDir, Filename: fs.filename,
			CsvTemplate: fs.csvTemplate, ParquetCompressionCodec: fs.codec, Hostname: id.hostname,
		}, check: &Check{NotChecked: notCheckedFile}}, nil
	case bootstrap.ExporterWebhook:
		return b.webhookExporter(id, exp)
	case bootstrap.ExporterLog:
		return builtExporter{
			Exporter: &logsexporter.Exporter{LogFormat: cmp.Or(exp.LogFormat, defaultLogFormatFor(exp.EventType))},
			check:    &Check{NotChecked: notCheckedLog},
		}, nil
	default: // bootstrap.ExporterOTel
		return builtExporter{Exporter: &opentelemetryexporter.Exporter{
			TracerName: exp.TracerName, TracerProvider: b.tracing().TracerProvider,
		}, check: &Check{NotChecked: notCheckedOTel}}, nil
	}
}

func (b Builder) webhookExporter(id *identity, exp *bootstrap.Exporter) (builtExporter, error) {
	if !exp.EndpointURL.IsSet() {
		return builtExporter{}, settingsError("endpointUrl", "is required")
	}

	endpoint, err := b.secret(id, "endpointUrl", exp.EndpointURL)
	if err != nil {
		return builtExporter{}, err
	}

	signingKey, err := b.secret(id, "secret", exp.Secret)
	if err != nil {
		return builtExporter{}, err
	}

	var headers map[string][]string

	if len(exp.Headers) > 0 {
		headers, err = b.headers(id, exp.Headers)
		if err != nil {
			return builtExporter{}, err
		}
	}

	hook := &webhookexporter.Exporter{
		EndpointURL: endpoint, Secret: signingKey, Meta: exp.Meta, Headers: headers, Hostname: id.hostname,
	}
	if client := b.webhookClient(); client != nil {
		hook.HTTPClient = client
	}

	return builtExporter{Exporter: hook, check: &Check{NotChecked: notCheckedWebhook}}, nil
}

// remoteExporter builds the exporters of the other clouds and of kafka. Their credentials are settings of the
// exporter, as in version 1: only the AWS kinds have connections.
func (b Builder) remoteExporter(id *identity, exp *bootstrap.Exporter) (builtExporter, error) {
	settings := newFileSettings(exp)

	switch exp.Kind {
	case bootstrap.ExporterGoogleStorage:
		err := needField("bucket", exp.Bucket)
		if err != nil {
			return builtExporter{}, err
		}

		options, err := b.googleOptions(id, exp)
		if err != nil {
			return builtExporter{}, err
		}

		gcs := &gcstorageexporter.Exporter{
			Bucket: exp.Bucket, Format: settings.format, Path: exp.Path, Filename: settings.filename,
			CsvTemplate: settings.csvTemplate, ParquetCompressionCodec: settings.codec, Options: options,
			Hostname: id.hostname,
		}

		return builtExporter{Exporter: gcs, closer: gcs, check: gcsCheck(exp.Bucket, options)}, nil
	case bootstrap.ExporterPubSub:
		return b.pubsubExporter(id, exp)
	case bootstrap.ExporterBigQuery:
		return b.bigqueryExporter(id, exp)
	case bootstrap.ExporterAzure:
		return b.azureExporter(id, exp, settings)
	default: // bootstrap.ExporterKafka
		if exp.Kafka == nil || exp.Kafka.Topic == "" || len(exp.Kafka.Addresses) == 0 {
			return builtExporter{}, settingsError("kafka", "needs a topic and addresses")
		}

		deadline := exporter.Config{
			Exporter:         nil,
			FlushInterval:    flushInterval(exp),
			MaxEventInMemory: 0,
			MaxQueuedEvents:  0,
			MaxBytes:         0,
			MaxFlushBackoff:  0,
			RetryMaxElapsed:  PipelineOf(exp).Retry.MaxElapsed,
			Now:              nil,
		}.FlushDeadline()

		kafkaCfg, err := b.kafkaSettings(id, exp.Kafka, deadline)
		if err != nil {
			return builtExporter{}, err
		}

		kafka := &kafkaexporter.Exporter{Format: settings.format, Settings: kafkaCfg, Tracing: b.tracing()}

		check := kafkaCheck(kafkaCfg.Config, kafkaCfg.Addresses, b.tracing())

		return builtExporter{Exporter: kafka, closer: kafka, check: check}, nil
	}
}

// googleOptions turns the credentials of the exporter into client options. Without credentials the client
// takes the application default credentials, as in version 1.
func (b Builder) googleOptions(id *identity, exp *bootstrap.Exporter) ([]option.ClientOption, error) {
	creds, err := b.secret(id, "googleCredentials", exp.GoogleCredentials)
	if err != nil || creds == "" {
		return b.seams().GoogleOptions, err
	}

	credentials := option.WithAuthCredentialsJSON(googlecreds.Type([]byte(creds)), []byte(creds))

	return append([]option.ClientOption{credentials}, b.seams().GoogleOptions...), nil
}

func (b Builder) pubsubExporter(id *identity, exp *bootstrap.Exporter) (builtExporter, error) {
	err := firstMissing([]field{{"projectId", exp.ProjectID}, {"topic", exp.Topic}})
	if err != nil {
		return builtExporter{}, err
	}

	options, err := b.googleOptions(id, exp)
	if err != nil {
		return builtExporter{}, err
	}

	pubsub := &pubsubexporterv2.Exporter{ProjectID: exp.ProjectID, Topic: exp.Topic, Options: options}

	return builtExporter{Exporter: pubsub, closer: pubsub, check: pubsubCheck(exp.ProjectID, exp.Topic, options)}, nil
}

func (b Builder) bigqueryExporter(id *identity, exp *bootstrap.Exporter) (builtExporter, error) {
	err := firstMissing([]field{{"projectId", exp.ProjectID}, {"datasetId", exp.DatasetID}})
	if err != nil {
		return builtExporter{}, err
	}

	creds, err := b.secret(id, "googleCredentials", exp.GoogleCredentials)
	if err != nil {
		return builtExporter{}, err
	}

	options, err := b.googleOptions(id, exp)
	if err != nil {
		return builtExporter{}, err
	}

	bigquery := &bigqueryexporter.Exporter{
		ProjectID: exp.ProjectID, DatasetID: exp.DatasetID, TableName: exp.TableName,
		GoogleCredentials: []byte(creds), AutoMigrate: exp.AutoMigrate, ClientOptions: b.seams().GoogleOptions,
	}

	check := bigqueryCheck(exp.ProjectID, exp.DatasetID, options)

	return builtExporter{Exporter: bigquery, closer: bigquery, check: check}, nil
}

func (b Builder) azureExporter(id *identity, exp *bootstrap.Exporter, settings fileSettings) (builtExporter, error) {
	err := firstMissing([]field{{"container", exp.Container}, {"accountName", exp.AccountName}})
	if err != nil {
		return builtExporter{}, err
	}

	key, err := b.secret(id, "accountKey", exp.AccountKey)
	if err != nil {
		return builtExporter{}, err
	}

	options := b.azureOptions()

	return builtExporter{Exporter: &azureexporter.Exporter{
		Container:               exp.Container,
		Format:                  settings.format,
		Path:                    exp.Path,
		Filename:                settings.filename,
		CsvTemplate:             settings.csvTemplate,
		ParquetCompressionCodec: settings.codec,
		Hostname:                id.hostname,
		AccountKey:              key,
		AccountName:             exp.AccountName,
		ClientOptions:           options,
	}, check: azureCheck(exp.AccountName, key, exp.Container, options)}, nil
}

// awsExporter builds the exporters that use a connection. The client or the configuration comes from the
// factory, by connection name: the exporter never builds its own and never reads the AWS environment.
func (b Builder) awsExporter(
	ctx context.Context, id *identity, exp *bootstrap.Exporter, conns map[string]bootstrap.Connection,
) (builtExporter, error) {
	var (
		built builtExporter
		conn  bootstrap.Connection
		err   error
	)

	switch exp.Kind {
	case bootstrap.ExporterS3:
		conn, err = connectionOf(conns, exp.Connection, bootstrap.TypeS3)
		if err == nil {
			built, err = b.s3Exporter(ctx, exp, conn, id.hostname)
		}
	case bootstrap.ExporterKinesis:
		conn, err = connectionOf(conns, exp.Connection, bootstrap.TypeKinesis)
		if err == nil {
			built, err = b.kinesisExporter(ctx, exp, conn)
		}
	case bootstrap.ExporterSQS:
		conn, err = connectionOf(conns, exp.Connection, bootstrap.TypeSQS)
		if err == nil {
			built, err = b.sqsExporter(ctx, exp, conn)
		}
	default: // bootstrap.ExporterRedshift
		conn, err = connectionOf(conns, exp.Connection, bootstrap.TypeRedshift)
		if err == nil {
			built, err = b.redshiftExporter(ctx, exp)
		}
	}

	if err != nil {
		return builtExporter{}, err
	}

	// after the factory built the configuration: its build count is part of the identity
	err = b.connectionIdentity(id, exp.Connection, conn)
	if err != nil {
		return builtExporter{}, err
	}

	built.check.Connection, built.check.Kind = exp.Connection, conn.Type()

	return built, nil
}

func (b Builder) s3Exporter(
	ctx context.Context,
	exp *bootstrap.Exporter,
	conn bootstrap.Connection,
	hostname string,
) (builtExporter, error) {
	if conn.S3.Bucket == "" {
		return builtExporter{}, settingsError("connection", "sets no bucket")
	}

	client, err := b.s3Client(ctx, exp.Connection)
	if err != nil {
		return builtExporter{}, err
	}

	fs := newFileSettings(exp)

	return builtExporter{Exporter: &s3exporterv2.Exporter{
		S3Client: client, Bucket: conn.S3.Bucket, Format: fs.format, S3Path: exp.Path, Filename: fs.filename,
		CsvTemplate: fs.csvTemplate, ParquetCompressionCodec: fs.codec, Hostname: hostname,
	}, check: s3Check(client, conn.S3.Bucket)}, nil
}

func (b Builder) kinesisExporter(
	ctx context.Context,
	exp *bootstrap.Exporter,
	conn bootstrap.Connection,
) (builtExporter, error) {
	name := exp.StreamName
	if name == "" && exp.StreamARN == "" {
		name = conn.Kinesis.Stream
	}

	if name == "" && exp.StreamARN == "" {
		return builtExporter{}, settingsError("streamName", "or streamArn is required (or stream on the connection)")
	}

	cfg, err := b.awsConfig(ctx, exp.Connection)
	if err != nil {
		return builtExporter{}, err
	}

	fs := newFileSettings(exp)

	return builtExporter{Exporter: &kinesisexporter.Exporter{
		Format: fs.format, AwsConfig: &cfg, KinesisOptions: b.Factory.KinesisOptions(),
		Settings: kinesisexporter.NewSettings(
			kinesisexporter.WithStreamArn(exp.StreamARN), kinesisexporter.WithStreamName(name)),
	}, check: kinesisCheck(kinesis.NewFromConfig(cfg, b.Factory.KinesisOptions()...), name, exp.StreamARN)}, nil
}

func (b Builder) sqsExporter(
	ctx context.Context,
	exp *bootstrap.Exporter,
	conn bootstrap.Connection,
) (builtExporter, error) {
	queue := cmp.Or(exp.QueueURL, conn.SQS.QueueURL)

	err := needField("queueUrl", queue)
	if err != nil {
		return builtExporter{}, err
	}

	cfg, err := b.awsConfig(ctx, exp.Connection)
	if err != nil {
		return builtExporter{}, err
	}

	return builtExporter{Exporter: &sqsexporter.Exporter{
		QueueURL: queue, AwsConfig: &cfg, SQSClientOptions: b.Factory.SQSOptions(),
	}, check: sqsCheck(sqs.NewFromConfig(cfg, b.Factory.SQSOptions()...), queue)}, nil
}

func (b Builder) redshiftExporter(ctx context.Context, exp *bootstrap.Exporter) (builtExporter, error) {
	err := needField("database", exp.Database)
	if err != nil {
		return builtExporter{}, err
	}

	if (exp.ClusterIdentifier == "") == (exp.WorkgroupName == "") {
		return builtExporter{}, settingsError("clusterIdentifier", "or workgroupName: exactly one is required")
	}

	cfg, err := b.awsConfig(ctx, exp.Connection)
	if err != nil {
		return builtExporter{}, err
	}

	return builtExporter{Exporter: &redshiftexporter.Exporter{
		ClusterIdentifier: exp.ClusterIdentifier, WorkgroupName: exp.WorkgroupName, Database: exp.Database,
		DBUser: exp.DBUser, SecretArn: exp.SecretARN, TableName: exp.TableName, AwsConfig: &cfg,
		AutoMigrate: exp.AutoMigrate, RedshiftOptions: b.Factory.RedshiftOptions(),
	}, check: redshiftCheck(
		redshiftdata.NewFromConfig(cfg, b.Factory.RedshiftOptions()...),
		cmp.Or(exp.ClusterIdentifier, exp.WorkgroupName),
	)}, nil
}

// quietWhileChecking makes the failure lines of the exporter wait for its start check, which retries the same failure.
func (d *ExporterDef) quietWhileChecking() {
	wrapper := d.wrapper()
	if wrapper != nil && d.Check != nil {
		wrapper.checking = &d.Check.pending
	}
}

// nameOwnCheck names the check of an exporter without a connection of the file by its own entry.
func nameOwnCheck(check *Check, name, kind string) {
	if check != nil && check.Connection == "" {
		check.Connection, check.Kind = "exporters."+name, kind
	}
}
