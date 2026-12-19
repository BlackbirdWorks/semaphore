package bootstrap

// Exporter kinds.
const (
	ExporterFile          = "file"
	ExporterWebhook       = "webhook"
	ExporterLog           = "log"
	ExporterS3            = "s3"
	ExporterKinesis       = "kinesis"
	ExporterGoogleStorage = "googleStorage"
	ExporterSQS           = "sqs"
	ExporterKafka         = "kafka"
	ExporterPubSub        = "pubsub"
	ExporterBigQuery      = "bigquery"
	ExporterRedshift      = "redshift"
	ExporterAzure         = "azureBlobStorage"
	ExporterOTel          = "opentelemetry"
	ExporterValkey        = "valkey"
	ExporterRedis         = "redis"
	ExporterPostgreSQL    = "postgresql"
	ExporterMongoDB       = "mongodb"
	ExporterDynamoDB      = "dynamodb"
)

// Exporter is an evaluation-data sink. Which keys apply depends on the kind. The AWS endpoint, region and
// credentials of version 1 are replaced by a reference to a connection.
type Exporter struct {
	Meta map[string]string `json:"meta,omitempty" validate:"-" yaml:"meta,omitempty"`

	Headers map[string]Secret `json:"headers,omitzero" validate:"dive" yaml:"headers,omitempty"`

	FlushInterval *Duration `json:"flushInterval,omitempty" validate:"omitempty,min=100ms" yaml:"flushInterval,omitempty"`

	MaxEventInMemory *int `json:"maxEventInMemory,omitempty" jsonschema:"minimum=1,default=100000" validate:"omitempty,min=1" yaml:"maxEventInMemory,omitempty"` //nolint:lll // struct tags can not be wrapped

	Retry *ExporterRetry `json:"retry,omitzero" yaml:"retry,omitempty"`

	// MaxBytes is the size of pending events that triggers a flush, and sets the hard limit of what the exporter keeps
	// queued: twice that size. Events past the limit are dropped and counted, an event larger than the limit by itself
	// as well. Default 8MiB; a larger value than 1GiB is refused. A negative value (in the Go API) turns both off for
	// the exporter and lifts the byte limit of the queue of its manager.
	MaxBytes *ByteSize `json:"maxBytes,omitempty" validate:"omitempty,max=1073741824" yaml:"maxBytes,omitempty"`

	BlockTimeout *Duration `json:"blockTimeout,omitempty" validate:"omitempty,max=10s" yaml:"blockTimeout,omitempty"`

	DrainTimeout *Duration `json:"drainTimeout,omitempty" validate:"omitempty,max=10m" yaml:"drainTimeout,omitempty"`

	Kafka *KafkaSettings `json:"kafka,omitzero" yaml:"kafka,omitempty"`

	// HourlyRetention is how long after its end an hourly usage bucket of a usage exporter lives. Unset means 168h
	// (7 days).
	HourlyRetention *Duration `json:"hourlyRetention,omitempty" validate:"-" yaml:"hourlyRetention,omitempty"`

	// DailyRetention is how long after its end a daily usage bucket of a usage exporter lives. Unset means 720h
	// (30 days).
	DailyRetention *Duration `json:"dailyRetention,omitempty" validate:"-" yaml:"dailyRetention,omitempty"`

	// LastUsedRetention is how long after its last use a flag stays in the last-use record of a usage exporter. Unset
	// means 8760h (365 days); 0 never prunes. It is independent of the bucket retentions.
	LastUsedRetention *Retention `json:"lastUsedRetention,omitempty" validate:"-" yaml:"lastUsedRetention,omitempty"`

	// HourlyBuckets turns the hourly buckets of a usage exporter off when false. Unset means on.
	HourlyBuckets *bool `json:"hourlyBuckets,omitempty" validate:"-" yaml:"hourlyBuckets,omitempty"`

	// DailyBuckets turns the daily buckets of a usage exporter off when false. Unset means on.
	DailyBuckets *bool `json:"dailyBuckets,omitempty" validate:"-" yaml:"dailyBuckets,omitempty"`

	// RollUp turns off, when false, the roll-up of closed usage buckets that the relay makes for a dynamodb usage
	// exporter. Unset means on (the relay then needs more permissions on the table).
	RollUp *bool `json:"rollUp,omitempty" validate:"-" yaml:"rollUp,omitempty"`

	// KeyPrefix starts the keys of a usage exporter that has a key prefix (valkey, redis), or the names of the two
	// collections of a mongodb one. Unset means semaphore:usage (semaphore_usage for mongodb).
	KeyPrefix string `json:"keyPrefix,omitempty" validate:"-" yaml:"keyPrefix,omitempty"`

	ClusterIdentifier string `json:"clusterIdentifier,omitempty" validate:"-" yaml:"clusterIdentifier,omitempty"`

	StreamName string `json:"streamName,omitempty" validate:"-" yaml:"streamName,omitempty"`

	EventType string `json:"eventType,omitempty" validate:"-" yaml:"eventType,omitempty"`

	Format string `json:"format,omitempty" validate:"omitempty,oneof=json csv parquet" yaml:"format,omitempty"` //nolint:lll // struct tags can not be wrapped

	OverflowPolicy string `json:"overflowPolicy,omitempty" validate:"overflow" yaml:"overflowPolicy,omitempty"`

	Filename string `json:"filename,omitempty" validate:"-" yaml:"filename,omitempty"`

	CsvTemplate string `json:"csvTemplate,omitempty" validate:"-" yaml:"csvTemplate,omitempty"`

	ParquetCompressionCodec string `json:"parquetCompressionCodec,omitempty" validate:"-" yaml:"parquetCompressionCodec,omitempty"` //nolint:lll // struct tags can not be wrapped

	Path string `json:"path,omitempty" validate:"-" yaml:"path,omitempty"`

	OutputDir string `json:"outputDir,omitempty" validate:"-" yaml:"outputDir,omitempty"`

	LogFormat string `json:"logFormat,omitempty" validate:"-" yaml:"logFormat,omitempty"`

	TracerName string `json:"tracerName,omitempty" validate:"-" yaml:"tracerName,omitempty"`

	Container string `json:"container,omitempty" validate:"-" yaml:"container,omitempty"`

	Bucket string `json:"bucket,omitempty" validate:"-" yaml:"bucket,omitempty"`

	AccountName string `json:"accountName,omitempty" validate:"-" yaml:"accountName,omitempty"`

	StreamARN string `json:"streamArn,omitempty" validate:"-" yaml:"streamArn,omitempty"`

	Connection string `json:"connection,omitempty" validate:"-" yaml:"connection,omitempty"`

	// ReadConnection is the connection of the same type (valkey, redis) that the usage read route of the ops port
	// reads the counters through; the exporter itself writes through Connection. Unset means Connection. It is for a
	// read-only replica cluster in the region of the relay (a Global Datastore secondary) while the counters are
	// written to the primary region.
	ReadConnection string `json:"readConnection,omitempty" validate:"-" yaml:"readConnection,omitempty"`

	QueueURL string `json:"queueUrl,omitempty" validate:"-" yaml:"queueUrl,omitempty"`

	ProjectID string `json:"projectId,omitempty" validate:"-" yaml:"projectId,omitempty"`

	DatasetID string `json:"datasetId,omitempty" validate:"-" yaml:"datasetId,omitempty"`

	Topic string `json:"topic,omitempty" validate:"-" yaml:"topic,omitempty"`

	// TableName is the table of a bigquery or redshift exporter, the start of the two table names of a postgresql
	// usage exporter, or the table of a dynamodb usage exporter (unset: semaphore_usage).
	TableName string `json:"tableName,omitempty" validate:"-" yaml:"tableName,omitempty"`

	// Database is the database of a redshift exporter, or of a mongodb one (unset: the database of its connection).
	Database string `json:"database,omitempty" validate:"-" yaml:"database,omitempty"`

	Kind string `json:"kind" jsonschema:"enum=file,enum=webhook,enum=log,enum=s3,enum=kinesis,enum=googleStorage,enum=sqs,enum=kafka,enum=pubsub,enum=bigquery,enum=redshift,enum=azureBlobStorage,enum=opentelemetry,enum=valkey,enum=redis,enum=postgresql,enum=mongodb,enum=dynamodb" validate:"-" yaml:"kind"` //nolint:lll // struct tags can not be wrapped

	WorkgroupName string `json:"workgroupName,omitempty" validate:"-" yaml:"workgroupName,omitempty"`

	DBUser string `json:"dbUser,omitempty" validate:"-" yaml:"dbUser,omitempty"`

	SecretARN string `json:"secretArn,omitempty" validate:"-" yaml:"secretArn,omitempty"`

	GoogleCredentials Secret `json:"googleCredentials,omitzero" yaml:"googleCredentials,omitempty"`
	AccountKey        Secret `json:"accountKey,omitzero"        yaml:"accountKey,omitempty"`
	Secret            Secret `json:"secret,omitzero"            yaml:"secret,omitempty"`
	EndpointURL       Secret `json:"endpointUrl,omitzero"       yaml:"endpointUrl,omitempty"`

	AutoMigrate bool `json:"autoMigrate,omitzero" validate:"-" yaml:"autoMigrate,omitempty"`
}

// The overflow policies of an exporter.
const (
	OverflowDropNewest = "dropNewest"
	OverflowDropOldest = "dropOldest"
	OverflowBlock      = "block"
)

// ExporterRetry is the retry of a failed export inside the pipeline: exponential backoff with jitter, bounded in
// attempts and in the time spent waiting. A batch that exhausts it is dropped and counted.
type ExporterRetry struct {
	// MaxAttempts counts the first attempt: 1 means no retry.
	MaxAttempts *int `json:"maxAttempts,omitempty" validate:"omitempty,min=1,max=20" yaml:"maxAttempts,omitempty"`

	// InitialBackoff is the wait before the first retry; it doubles up to MaxBackoff.
	InitialBackoff *Duration `json:"initialBackoff,omitempty" validate:"omitempty,max=10m" yaml:"initialBackoff,omitempty"`

	// MaxBackoff caps one wait.
	MaxBackoff *Duration `json:"maxBackoff,omitempty" validate:"omitempty,max=10m" yaml:"maxBackoff,omitempty"`

	// MaxElapsed caps the time of the retry of one flush: its waits and its attempts.
	MaxElapsed *Duration `json:"maxElapsed,omitempty" validate:"omitempty,max=1h" yaml:"maxElapsed,omitempty"`

	// OnExhausted says what becomes of a batch that fails every attempt: keep (default) hands it back to be sent again
	// at the next flush, drop drops it and counts it.
	OnExhausted string `json:"onExhausted,omitempty" validate:"oneof=keep drop" yaml:"onExhausted,omitempty"`
}

// What an exporter does with a batch that exhausted its retry.
const (
	RetryKeep = "keep"
	RetryDrop = "drop"
)

// Notifier kinds.
const (
	NotifierSlack          = "slack"
	NotifierMicrosoftTeams = "microsoftteams"
	NotifierWebhook        = "webhook"
	NotifierDiscord        = "discord"
)

// Notifier sends flag changes. Which keys apply depends on the kind. The relay builds and runs them from the
// bootstrap file.
type Notifier struct {
	Meta map[string]string `json:"meta,omitempty" validate:"-" yaml:"meta,omitempty"`

	Headers map[string]Secret `json:"headers,omitzero" validate:"-" yaml:"headers,omitempty"`

	Kind        string `json:"kind"                 jsonschema:"enum=slack,enum=microsoftteams,enum=webhook,enum=discord" validate:"-" yaml:"kind"` //nolint:lll // struct tags can not be wrapped
	WebhookURL  Secret `json:"webhookUrl,omitzero"  yaml:"webhookUrl,omitempty"`
	EndpointURL Secret `json:"endpointUrl,omitzero" yaml:"endpointUrl,omitempty"`
	Secret      Secret `json:"secret,omitzero"      yaml:"secret,omitempty"`
}
