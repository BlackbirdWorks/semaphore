package events_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/notifier/discordnotifier"
	"github.com/blackbirdworks/semaphore/notifier/microsoftteamsnotifier"
	"github.com/blackbirdworks/semaphore/notifier/slacknotifier"
	"github.com/blackbirdworks/semaphore/notifier/webhooknotifier"
)

const connections = `version: 2
connections:
  s3c: {type: s3, region: us-east-1, bucket: acme-events, endpoint: "http://127.0.0.1:4566", pathStyle: true,
        credentials: {type: static, accessKeyId: {fromEnv: AK}, secretAccessKey: {fromEnv: SK}}}
  s3nobucket: {type: s3, region: us-east-1}
  kin: {type: kinesis, region: eu-west-1, stream: conn-stream, endpoint: "http://127.0.0.1:4567",
        credentials: {type: static, accessKeyId: {fromEnv: AK}, secretAccessKey: {fromEnv: SK}}}
  kinnostream: {type: kinesis, region: eu-west-1}
  sqsc: {type: sqs, region: us-west-2, queueUrl: "http://sqs.local/queue/conn"}
  sqsnoqueue: {type: sqs, region: us-west-2}
  rs: {type: redshift, region: us-east-2}
`

const (
	featureOnlyField = "{{ .Variation}}"
	noSuchField      = "{{ .NoSuchField}}"
	brokenTemplate   = "{{ .Value"
	csvSetting       = "csvTemplate"
	logSetting       = "logFormat"
)

const headerXA = "X-A"

// exporterDefaultValues are the defaults of an exporter that the loader does not fill in: the ones of version 1 of the
// configuration, which the relay kept.
type exporterDefaultValues struct {
	Format                  string
	LogFormat               string
	FileName                string
	CsvFormat               string
	ParquetCompressionCodec string
	FlushInterval           time.Duration
	MaxEventInMemory        int64
}

// buildEnv is the environment the configurations of these tests are read with: a new map on every call.
func buildEnv() map[string]string {
	return map[string]string{
		"AK": "AKIDEXAMPLE", "SK": "sk-example", envURL: hookURL, envSecret(): secretValue(),
		envHeader: headerValue, "CREDS": `{"type":"service_account"}`, "KEY": "azure-key",
	}
}

// parse returns the configuration made of the connections above and the exporters and notifiers of body.
func parse(tb testing.TB, body string) (*bootstrap.Config, bootstrap.LoadOptions) {
	tb.Helper()

	return parseDoc(tb, connections+body, buildEnv())
}

func exporterDefaults() exporterDefaultValues {
	return exporterDefaultValues{
		Format:    "JSON",
		LogFormat: "[{{ .FormattedDate}}] user=\"{{ .UserKey}}\", flag=\"{{ .Key}}\", value=\"{{ .Value}}\"",
		FileName:  "flag-variation-{{ .Hostname}}-{{ .Timestamp}}.{{ .Format}}",
		CsvFormat: "{{ .Kind}};{{ .ContextKind}};{{ .UserKey}};{{ .CreationDate}};{{ .Key}};{{ .Variation}};" +
			"{{ .Value}};{{ .Default}};{{ .Source}}\n",
		ParquetCompressionCodec: "SNAPPY",
		FlushInterval:           60000 * time.Millisecond,
		MaxEventInMemory:        100000,
	}
}

func TestBuilder_ExporterKinds(t *testing.T) {
	t.Parallel()

	defaults := exporterDefaults()

	format := bootstrap.DefaultExportFormat // the loader fills it in: the exporters read the format case-insensitively

	tests := []struct {
		want     exporter.Exporter
		name     string
		body     string
		wantKind string
		// wantCloser says that the exporter holds a client that the definition releases.
		wantCloser bool
	}{
		{
			name: "file with defaults", wantKind: bootstrap.ExporterFile,
			body: "exporters:\n  e: {kind: file, outputDir: /var/events}\n",
			want: &fileexporter.Exporter{
				Format: format, OutputDir: "/var/events", Filename: defaults.FileName, CsvTemplate: defaults.CsvFormat,
				ParquetCompressionCodec: defaults.ParquetCompressionCodec,
			},
		},
		{
			name:     "file with settings",
			wantKind: bootstrap.ExporterFile,
			body: "exporters:\n  e: {kind: file, outputDir: /o, format: csv, filename: f.csv, csvTemplate: '{{.Key}}',\n" +
				"        parquetCompressionCodec: GZIP}\n",
			want: &fileexporter.Exporter{
				Format:                  "csv",
				OutputDir:               "/o",
				Filename:                "f.csv",
				CsvTemplate:             "{{.Key}}",
				ParquetCompressionCodec: "GZIP",
			},
		},
		{
			name:     kindWebhook,
			wantKind: bootstrap.ExporterWebhook,
			body: "exporters:\n  e: {kind: webhook, endpointUrl: {fromEnv: URL}, secret: {fromEnv: SECRET},\n" +
				"        headers: {X-A: {fromEnv: HDR}}, meta: {env: prod}}\n",
			want: &webhookexporter.Exporter{
				EndpointURL: hookURL, Secret: secretValue(), Meta: map[string]string{"env": "prod"},
				Headers: map[string][]string{headerXA: {headerValue}},
			},
		},
		{
			name:     "webhook header names are canonical",
			wantKind: bootstrap.ExporterWebhook,
			body: "exporters:\n  e: {kind: webhook, endpointUrl: {fromEnv: URL}, secret: {fromEnv: SECRET},\n" +
				"        headers: {x-a: {fromEnv: HDR}}}\n",
			want: &webhookexporter.Exporter{
				EndpointURL: hookURL, Secret: secretValue(),
				Headers: map[string][]string{headerXA: {headerValue}},
			},
		},
		{
			name:     "webhook without headers keeps them nil",
			wantKind: bootstrap.ExporterWebhook,
			body:     "exporters:\n  e: {kind: webhook, endpointUrl: {fromEnv: URL}, secret: {fromEnv: SECRET}}\n",
			want:     &webhookexporter.Exporter{EndpointURL: hookURL, Secret: secretValue()},
		},
		{
			name:     "webhook with an empty header map keeps them nil",
			wantKind: bootstrap.ExporterWebhook,
			body: "exporters:\n  e: {kind: webhook, endpointUrl: {fromEnv: URL}, secret: {fromEnv: SECRET},\n" +
				"        headers: {}}\n",
			want: &webhookexporter.Exporter{EndpointURL: hookURL, Secret: secretValue()},
		},
		{
			name: "log with defaults", wantKind: bootstrap.ExporterLog,
			body: "exporters:\n  e: {kind: log}\n",
			want: &logsexporter.Exporter{LogFormat: defaults.LogFormat},
		},
		{
			name: "log with a format", wantKind: bootstrap.ExporterLog,
			body: "exporters:\n  e: {kind: log, logFormat: '{{.Key}}'}\n",
			want: &logsexporter.Exporter{LogFormat: "{{.Key}}"},
		},
		{
			name: "google storage", wantKind: bootstrap.ExporterGoogleStorage, wantCloser: true,
			body: "exporters:\n  e: {kind: googleStorage, bucket: b, path: p}\n",
			want: &gcstorageexporter.Exporter{
				Bucket: "b", Format: format, Path: "p", Filename: defaults.FileName, CsvTemplate: defaults.CsvFormat,
				ParquetCompressionCodec: defaults.ParquetCompressionCodec,
			},
		},
		{
			name: "kafka", wantKind: bootstrap.ExporterKafka, wantCloser: true,
			body: "exporters:\n  e: {kind: kafka, kafka: {topic: t, addresses: ['a:9092', 'b:9092']}}\n",
			want: &kafkaexporter.Exporter{
				Format: defaults.Format,
				Settings: kafkaexporter.Settings{
					Topic:     "t",
					Addresses: []string{"a:9092", "b:9092"},
					Config:    nil,
				},
			},
		},
		{
			name: "pubsub", wantKind: bootstrap.ExporterPubSub, wantCloser: true,
			body: "exporters:\n  e: {kind: pubsub, projectId: p, topic: t}\n",
			want: &pubsubexporterv2.Exporter{ProjectID: "p", Topic: "t"},
		},
		{
			name:       "bigquery",
			wantKind:   bootstrap.ExporterBigQuery,
			wantCloser: true,
			body: "exporters:\n  e: {kind: bigquery, projectId: p, datasetId: ds, tableName: tb,\n" +
				"        googleCredentials: {fromEnv: CREDS}}\n",
			want: &bigqueryexporter.Exporter{
				ProjectID: "p", DatasetID: "ds", TableName: "tb", GoogleCredentials: []byte(buildEnv()["CREDS"]),
			},
		},
		{
			name:     "azure",
			wantKind: bootstrap.ExporterAzure,
			body: "exporters:\n  e: {kind: azureBlobStorage, container: c, accountName: acc,\n" +
				"        accountKey: {fromEnv: KEY}, path: p}\n",
			want: &azureexporter.Exporter{
				Container:               "c",
				AccountName:             "acc",
				AccountKey:              "azure-key",
				Format:                  format,
				Path:                    "p",
				Filename:                defaults.FileName,
				CsvTemplate:             defaults.CsvFormat,
				ParquetCompressionCodec: defaults.ParquetCompressionCodec,
			},
		},
		{
			name: kindOTelName, wantKind: bootstrap.ExporterOTel,
			body: "exporters:\n  e: {kind: opentelemetry, tracerName: tr}\n",
			want: &opentelemetryexporter.Exporter{TracerName: "tr"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parse(t, tt.body)
			built, err := events.Builder{Secrets: opts}.Exporters(context.Background(), events.SpecsFrom(cfg))
			require.NoError(t, err)
			require.Len(t, built, 1)

			assert.Equal(t, "e", built[0].Name)
			assert.Equal(t, tt.wantKind, built[0].Kind)

			got := built[0].Inner.Reveal()
			if kafka, isKafka := got.(*kafkaexporter.Exporter); isKafka {
				// the relay always builds the sarama configuration (its bounds follow the flush deadline, see
				// TestKafkaBoundsOfASendFollowTheFlushDeadline); it is not comparable
				require.NotNil(t, kafka.Settings.Config)

				kafka.Settings.Config = nil
			}

			assert.Equal(t, tt.want, got)

			if tt.wantCloser {
				assert.Same(t, built[0].Inner.Reveal(), built[0].Closer)
			} else {
				assert.Nil(t, built[0].Closer)
			}

			assert.Equal(
				t,
				defaults.FlushInterval,
				built[0].Config.FlushInterval,
				"the default flush interval of version 1",
			)
			assert.Equal(t, defaults.MaxEventInMemory, built[0].Config.MaxEventInMemory, "the default of version 1")
			assert.NotEmpty(t, built[0].Identity)
		})
	}
}

func TestBuilder_FlushSettings(t *testing.T) {
	t.Parallel()

	cfg, opts := parse(t, "exporters:\n  e: {kind: log, flushInterval: 5s, maxEventInMemory: 7}\n")
	built, err := events.Builder{Secrets: opts}.Exporters(context.Background(), events.SpecsFrom(cfg))
	require.NoError(t, err)

	assert.Equal(t, 5*time.Second, built[0].Config.FlushInterval)
	assert.Equal(t, int64(7), built[0].Config.MaxEventInMemory)
}

func TestBuilder_GoogleCredentialsBecomeAClientOption(t *testing.T) {
	t.Parallel()

	body := "exporters:\n  gcs: {kind: googleStorage, bucket: b, googleCredentials: {fromEnv: CREDS}}\n" +
		"  ps: {kind: pubsub, projectId: p, topic: t, googleCredentials: {fromEnv: CREDS}}\n"
	cfg, opts := parse(t, body)

	built, err := events.Builder{Secrets: opts}.Exporters(context.Background(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.Len(t, built, 2)

	assert.Len(
		t,
		inner[*gcstorageexporter.Exporter](t, &built[0]).Options,
		1,
	)
	assert.Len(
		t,
		inner[*pubsubexporterv2.Exporter](t, &built[1]).Options,
		1,
	)
}

// The kind of the credentials decides how the client reads them: a credential file of another kind than a service
// account (workload identity federation, an authorized user) is not read as one.
func TestBuilder_GoogleCredentialsKeepTheirType(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		creds string
		want  option.CredentialsType
	}{
		{name: "service account", creds: `{"type":"service_account"}`, want: option.ServiceAccount},
		{name: "workload identity federation", creds: `{"type":"external_account"}`, want: option.ExternalAccount},
		{name: "authorized user", creds: `{"type":"authorized_user"}`, want: option.AuthorizedUser},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			body := connections + "exporters:\n  gcs: {kind: googleStorage, bucket: b, googleCredentials: {fromEnv: CREDS}}\n" +
				"  ps: {kind: pubsub, projectId: p, topic: t, googleCredentials: {fromEnv: CREDS}}\n"
			cfg, opts := parseDoc(t, body, map[string]string{"CREDS": tt.creds})

			built, err := events.Builder{Secrets: opts}.Exporters(context.Background(), events.SpecsFrom(cfg))
			require.NoError(t, err)
			require.Len(t, built, 2)

			want := []option.ClientOption{option.WithAuthCredentialsJSON(tt.want, []byte(tt.creds))}
			assert.Equal(t, want, inner[*gcstorageexporter.Exporter](t, &built[0]).Options)
			assert.Equal(t, want, inner[*pubsubexporterv2.Exporter](t, &built[1]).Options)
		})
	}
}

func TestBuilder_AWSExportersTakeTheirClientFromTheFactory(t *testing.T) {
	t.Parallel()

	body := `exporters:
  s3-a: {kind: s3, connection: s3c, path: a/b}
  s3-b: {kind: s3, connection: s3c, format: csv}
  kin-a: {kind: kinesis, connection: kin}
  kin-b: {kind: kinesis, connection: kin, streamName: own-stream}
  kin-arn: {kind: kinesis, connection: kin, streamArn: "arn:aws:kinesis:eu-west-1:1:stream/x"}
  sqs-a: {kind: sqs, connection: sqsc}
  sqs-b: {kind: sqs, connection: sqsc, queueUrl: "http://sqs.local/queue/own"}
  rs-a: {kind: redshift, connection: rs, database: db, clusterIdentifier: cl, tableName: tb, autoMigrate: true}
`
	cfg, opts := parse(t, body)
	fac := connectionFactory(t, cfg, opts)

	built, err := events.Builder{Factory: fac, Secrets: opts}.Exporters(context.Background(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.Len(t, built, 8)

	byName := map[string]*events.ExporterDef{}
	for i := range built {
		byName[built[i].Name] = &built[i]
	}

	s3Client, err := fac.S3(context.Background(), connS3C)
	require.NoError(t, err)

	for _, name := range []string{"s3-a", "s3-b"} {
		exp := inner[*s3exporterv2.Exporter](t, byName[name])
		assert.Same(t, exp.S3Client, s3Client, "%s uses the one client of the connection", name)
		assert.Equal(t, "acme-events", exp.Bucket, "the bucket is the one of the connection")
		assert.Nil(t, exp.AwsConfig, "no configuration is loaded from the environment")
	}

	assert.Equal(t, "a/b", inner[*s3exporterv2.Exporter](t, byName["s3-a"]).S3Path)
	assert.Equal(t, "csv", inner[*s3exporterv2.Exporter](t, byName["s3-b"]).Format)

	for name, wantStream := range map[string]string{"kin-a": "conn-stream", "kin-b": "own-stream"} {
		exp := inner[*kinesisexporter.Exporter](t, byName[name])
		require.NotNil(t, exp.Settings.StreamName)
		assert.Equal(t, wantStream, *exp.Settings.StreamName)
		require.NotNil(t, exp.AwsConfig)
		assert.Equal(t, "eu-west-1", exp.AwsConfig.Region)
		require.NotNil(t, exp.AwsConfig.BaseEndpoint)
		assert.Equal(t, "http://127.0.0.1:4567", *exp.AwsConfig.BaseEndpoint, "the endpoint of the connection")
	}

	arn := inner[*kinesisexporter.Exporter](t, byName["kin-arn"])
	require.NotNil(t, arn.Settings.StreamArn)
	assert.Nil(t, arn.Settings.StreamName, "an ARN of the exporter wins over the stream of the connection")

	assert.Equal(
		t,
		"http://sqs.local/queue/conn",
		inner[*sqsexporter.Exporter](t, byName["sqs-a"]).QueueURL,
	)
	assert.Equal(
		t,
		"http://sqs.local/queue/own",
		inner[*sqsexporter.Exporter](t, byName["sqs-b"]).QueueURL,
	)
	assert.Equal(
		t,
		"us-west-2",
		inner[*sqsexporter.Exporter](t, byName["sqs-a"]).AwsConfig.Region,
	)

	redshift := inner[*redshiftexporter.Exporter](t, byName["rs-a"])
	assert.Equal(t, "cl", redshift.ClusterIdentifier)
	assert.True(t, redshift.AutoMigrate)
	assert.Equal(t, "us-east-2", redshift.AwsConfig.Region)

	// 8 exporters on 4 connections: one configuration (and one S3 client) per connection
	assert.Equal(t, map[string]int{connS3C: 1, connKin: 1, connSQS: 1, "rs": 1}, fac.Builds())
}

func TestBuilder_ExporterErrors(t *testing.T) {
	t.Parallel()

	type exps = map[string]bootstrap.Exporter

	tests := []struct {
		wantErr   error
		exporters exps
		factory   func(tb testing.TB, cfg *bootstrap.Config, opts bootstrap.LoadOptions) *connection.Factory
		secrets   func(opts bootstrap.LoadOptions) bootstrap.LoadOptions
		name      string
		body      string
		wantName  string
		wantIndex int
	}{
		{
			name: "unknown kind", wantErr: events.ErrUnknownKind, wantIndex: 1, wantName: nameBad,
			exporters: exps{"a": {Kind: bootstrap.ExporterLog}, nameBad: {Kind: kindNope}},
		},
		{
			name:      "file without outputDir",
			wantErr:   events.ErrInvalidSettings,
			wantIndex: 2,
			wantName:  nameBad,
			exporters: exps{
				"a":     {Kind: bootstrap.ExporterLog},
				"b":     {Kind: bootstrap.ExporterLog},
				nameBad: {Kind: bootstrap.ExporterFile},
			},
		},
		{
			name: "an event type that is not known", wantErr: events.ErrUnsupportedEventType, wantName: nameBad,
			exporters: exps{nameBad: {Kind: bootstrap.ExporterLog, EventType: "metrics"}},
		},
		{
			name: "webhook without endpoint", wantErr: events.ErrInvalidSettings, wantName: nameBad,
			exporters: exps{nameBad: {Kind: bootstrap.ExporterWebhook}},
		},
		{
			name:     "secret that does not resolve",
			wantErr:  events.ErrUnresolvedSecret,
			wantName: nameBad,
			secrets:  noSecrets,
			body:     "exporters:\n  bad: {kind: webhook, endpointUrl: {fromEnv: URL}}\n",
		},
		{
			name:     "webhook header set twice under different case",
			wantErr:  events.ErrInvalidSettings,
			wantName: nameBad,
			body: "exporters:\n  bad: {kind: webhook, endpointUrl: {fromEnv: URL},\n" +
				"        headers: {x-a: {fromEnv: HDR}, X-A: {fromEnv: HDR}}}\n",
		},
		{
			name: "google storage without bucket", wantErr: events.ErrInvalidSettings, wantName: nameBad,
			exporters: exps{nameBad: {Kind: bootstrap.ExporterGoogleStorage}},
		},
		{
			name: "pubsub without topic", wantErr: events.ErrInvalidSettings, wantName: nameBad,
			exporters: exps{nameBad: {Kind: bootstrap.ExporterPubSub, ProjectID: "p"}},
		},
		{
			name: "bigquery without dataset", wantErr: events.ErrInvalidSettings, wantName: nameBad,
			exporters: exps{nameBad: {Kind: bootstrap.ExporterBigQuery, ProjectID: "p"}},
		},
		{
			name: "azure without container", wantErr: events.ErrInvalidSettings, wantName: nameBad,
			exporters: exps{nameBad: {Kind: bootstrap.ExporterAzure, AccountName: "a"}},
		},
		{
			name: "kafka without addresses", wantErr: events.ErrInvalidSettings, wantName: nameBad,
			exporters: exps{nameBad: {Kind: bootstrap.ExporterKafka, Kafka: &bootstrap.KafkaSettings{Topic: "t"}}},
		},
		{
			name:      "s3 without a connection",
			wantErr:   events.ErrInvalidSettings,
			wantName:  nameBad,
			factory:   plainFactory,
			exporters: exps{nameBad: {Kind: bootstrap.ExporterS3}},
		},
		{
			name:      "s3 with an unknown connection",
			wantErr:   events.ErrUnknownConnection,
			wantName:  nameBad,
			factory:   plainFactory,
			exporters: exps{nameBad: {Kind: bootstrap.ExporterS3, Connection: kindNope}},
		},
		{
			name:      "s3 on a kinesis connection",
			wantErr:   events.ErrWrongConnectionKind,
			wantName:  nameBad,
			factory:   plainFactory,
			exporters: exps{nameBad: {Kind: bootstrap.ExporterS3, Connection: connKin}},
		},
		{
			name:      "kinesis on an s3 connection",
			wantErr:   events.ErrWrongConnectionKind,
			wantName:  nameBad,
			factory:   plainFactory,
			exporters: exps{nameBad: {Kind: bootstrap.ExporterKinesis, Connection: connS3C}},
		},
		{
			name:      "sqs on a redshift connection",
			wantErr:   events.ErrWrongConnectionKind,
			wantName:  nameBad,
			factory:   plainFactory,
			exporters: exps{nameBad: {Kind: bootstrap.ExporterSQS, Connection: "rs"}},
		},
		{
			name:      "redshift on an sqs connection",
			wantErr:   events.ErrWrongConnectionKind,
			wantName:  nameBad,
			factory:   plainFactory,
			exporters: exps{nameBad: {Kind: bootstrap.ExporterRedshift, Connection: connSQS}},
		},
		{
			name:      "s3 connection without a bucket",
			wantErr:   events.ErrInvalidSettings,
			wantName:  nameBad,
			factory:   plainFactory,
			exporters: exps{nameBad: {Kind: bootstrap.ExporterS3, Connection: "s3nobucket"}},
		},
		{
			name:      "kinesis without a stream",
			wantErr:   events.ErrInvalidSettings,
			wantName:  nameBad,
			factory:   plainFactory,
			exporters: exps{nameBad: {Kind: bootstrap.ExporterKinesis, Connection: "kinnostream"}},
		},
		{
			name: "sqs without a queue", wantErr: events.ErrInvalidSettings, wantName: nameBad, factory: plainFactory,
			exporters: exps{nameBad: {Kind: bootstrap.ExporterSQS, Connection: "sqsnoqueue"}},
		},
		{
			name:      "redshift without a database",
			wantErr:   events.ErrInvalidSettings,
			wantName:  nameBad,
			factory:   plainFactory,
			exporters: exps{nameBad: {Kind: bootstrap.ExporterRedshift, Connection: "rs", ClusterIdentifier: "c"}},
		},
		{
			name:     "redshift with cluster and workgroup",
			wantErr:  events.ErrInvalidSettings,
			wantName: nameBad,
			factory:  plainFactory,
			exporters: exps{nameBad: {
				Kind:              bootstrap.ExporterRedshift,
				Connection:        "rs",
				Database:          "d",
				ClusterIdentifier: "c",
				WorkgroupName:     "w",
			}},
		},
		{
			name: "an AWS kind without a factory", wantErr: events.ErrConnectionClient, wantName: nameBad,
			exporters: exps{nameBad: {Kind: bootstrap.ExporterSQS, Connection: connSQS}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parse(t, tt.body)

			specs := events.SpecsFrom(cfg)
			if tt.exporters != nil {
				specs.Exporters = tt.exporters
			}

			builder := events.Builder{Secrets: opts}
			if tt.factory != nil {
				builder.Factory = tt.factory(t, cfg, opts)
			}

			if tt.secrets != nil {
				builder.Secrets = tt.secrets(opts)
			}

			built, err := builder.Exporters(context.Background(), specs)
			require.ErrorIs(t, err, tt.wantErr)
			assert.Nil(t, built, "no exporter when one failed")

			var entry *events.EntryError

			require.ErrorAs(t, err, &entry)
			assert.Equal(t, "exporters", entry.Resource)
			assert.Equal(t, tt.wantIndex, entry.Index)
			assert.Equal(t, tt.wantName, entry.Name)
			assert.Contains(t, err.Error(), fmt.Sprintf("exporters[%d] %q", tt.wantIndex, tt.wantName))
		})
	}
}

func TestBuilder_FactoryWithoutTheConnection(t *testing.T) {
	t.Parallel()

	cfg, opts := parse(t, "exporters:\n  e: {kind: sqs, connection: sqsc}\n")

	// the bootstrap file names the connection, the factory does not know it
	builder := events.Builder{Factory: connectionFactory(t, &bootstrap.Config{}, opts), Secrets: opts}

	_, err := builder.Exporters(context.Background(), events.SpecsFrom(cfg))
	require.ErrorIs(t, err, events.ErrConnectionClient)
}

func TestBuilder_ReportsEveryFailingEntry(t *testing.T) {
	t.Parallel()

	specs := events.Specs{Exporters: map[string]bootstrap.Exporter{
		"a": {Kind: bootstrap.ExporterFile}, "b": {Kind: bootstrap.ExporterLog}, "c": {Kind: bootstrap.ExporterWebhook},
	}}

	_, err := events.Builder{}.Exporters(context.Background(), specs)
	require.ErrorIs(t, err, events.ErrInvalidSettings)

	joined, ok := err.(interface{ Unwrap() []error })
	require.True(t, ok)
	require.Len(t, joined.Unwrap(), 2, "a and c")

	var first, second *events.EntryError

	require.ErrorAs(t, joined.Unwrap()[0], &first)
	require.ErrorAs(t, joined.Unwrap()[1], &second)
	assert.Equal(t, []string{"a", "c"}, []string{first.Name, second.Name})
	assert.Equal(t, []int{0, 2}, []int{first.Index, second.Index})
}

func TestBuilder_NotifierKinds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want     notifier.Notifier
		name     string
		body     string
		wantKind string
	}{
		{
			name: "slack", wantKind: bootstrap.NotifierSlack,
			body: "notifiers:\n  n: {kind: slack, webhookUrl: {fromEnv: URL}}\n",
			want: &slacknotifier.Notifier{SlackWebhookURL: hookURL},
		},
		{
			name: "microsoft teams", wantKind: bootstrap.NotifierMicrosoftTeams,
			body: "notifiers:\n  n: {kind: microsoftteams, webhookUrl: {fromEnv: URL}}\n",
			want: &microsoftteamsnotifier.Notifier{MicrosoftTeamsWebhookURL: hookURL},
		},
		{
			name: "discord", wantKind: bootstrap.NotifierDiscord,
			body: "notifiers:\n  n: {kind: discord, webhookUrl: {fromEnv: URL}}\n",
			want: &discordnotifier.Notifier{DiscordWebhookURL: hookURL},
		},
		{
			name:     kindWebhook,
			wantKind: bootstrap.NotifierWebhook,
			body: "notifiers:\n  n: {kind: webhook, endpointUrl: {fromEnv: URL}, secret: {fromEnv: SECRET},\n" +
				"        headers: {X-A: {fromEnv: HDR}}, meta: {env: prod}}\n",
			want: &webhooknotifier.Notifier{
				EndpointURL: hookURL, Secret: secretValue(), Meta: map[string]string{"env": "prod"},
				Headers: map[string][]string{headerXA: {headerValue}},
			},
		},
		{
			name:     "webhook notifier header names are canonical",
			wantKind: bootstrap.NotifierWebhook,
			body: "notifiers:\n  n: {kind: webhook, endpointUrl: {fromEnv: URL}, secret: {fromEnv: SECRET},\n" +
				"        headers: {x-a: {fromEnv: HDR}}}\n",
			want: &webhooknotifier.Notifier{
				EndpointURL: hookURL, Secret: secretValue(),
				Headers: map[string][]string{headerXA: {headerValue}},
			},
		},
		{
			name:     "webhook notifier without headers keeps them nil",
			wantKind: bootstrap.NotifierWebhook,
			body:     "notifiers:\n  n: {kind: webhook, endpointUrl: {fromEnv: URL}, secret: {fromEnv: SECRET}}\n",
			want:     &webhooknotifier.Notifier{EndpointURL: hookURL, Secret: secretValue()},
		},
		{
			name:     "webhook notifier with an empty header map keeps them nil",
			wantKind: bootstrap.NotifierWebhook,
			body: "notifiers:\n  n: {kind: webhook, endpointUrl: {fromEnv: URL}, secret: {fromEnv: SECRET},\n" +
				"        headers: {}}\n",
			want: &webhooknotifier.Notifier{EndpointURL: hookURL, Secret: secretValue()},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parse(t, tt.body)
			built, err := events.Builder{Secrets: opts}.Notifiers(context.Background(), events.SpecsFrom(cfg))
			require.NoError(t, err)
			require.Len(t, built, 1)
			assert.Equal(t, "n", built[0].Name)
			assert.Equal(t, tt.wantKind, built[0].Kind)
			assert.Equal(t, tt.want, built[0].Notifier.Reveal())
		})
	}
}

func TestBuilder_NotifierErrors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		specs   map[string]bootstrap.Notifier
		wantErr error
		name    string
		body    string
	}{
		{
			name:    "unknown kind",
			specs:   map[string]bootstrap.Notifier{"n": {Kind: "pager"}},
			wantErr: events.ErrUnknownKind,
		},
		{
			name:    "chat without a url",
			specs:   map[string]bootstrap.Notifier{"n": {Kind: bootstrap.NotifierSlack}},
			wantErr: events.ErrInvalidSettings,
		},
		{
			name:    "webhook without an endpoint",
			specs:   map[string]bootstrap.Notifier{"n": {Kind: bootstrap.NotifierWebhook}},
			wantErr: events.ErrInvalidSettings,
		},
		{
			name: "webhook header set twice under different case",
			body: "notifiers:\n  n: {kind: webhook, endpointUrl: {fromEnv: URL},\n" +
				"        headers: {x-a: {fromEnv: HDR}, X-A: {fromEnv: HDR}}}\n",
			wantErr: events.ErrInvalidSettings,
		},
		{
			name:    "secret that does not resolve",
			body:    "notifiers:\n  n: {kind: discord, webhookUrl: {fromEnv: MISSING}}\n",
			wantErr: events.ErrUnresolvedSecret,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parse(t, tt.body)
			specs := events.SpecsFrom(cfg)

			if tt.specs != nil {
				specs.Notifiers = tt.specs
			}

			built, err := events.Builder{Secrets: opts}.Notifiers(context.Background(), specs)
			require.ErrorIs(t, err, tt.wantErr)
			assert.Nil(t, built)

			var entry *events.EntryError

			require.ErrorAs(t, err, &entry)
			assert.Equal(t, "notifiers", entry.Resource)
			assert.Equal(t, "n", entry.Name)
		})
	}
}

// TestBuilder_Identity checks what changes the identity of an entry, and what does not.
func TestBuilder_Identity(t *testing.T) {
	t.Parallel()

	const entry = "exporters:\n  e: {kind: webhook, endpointUrl: {fromEnv: URL}, secret: {fromEnv: SECRET}}\n"

	identityOf := func(t *testing.T, body string, env map[string]string) string {
		t.Helper()

		cfg, opts := parseDoc(t, connections+body, env)
		built, err := events.Builder{Secrets: opts}.Exporters(context.Background(), events.SpecsFrom(cfg))
		require.NoError(t, err)

		return built[0].Identity
	}

	rotated := buildEnv()
	rotated["SECRET"] = "another-signing-key"

	tests := []struct {
		env  map[string]string
		want assert.ComparisonAssertionFunc
		name string
		body string
	}{
		{name: "the same spec", body: entry, env: buildEnv(), want: assert.Equal},
		{name: "a rotated secret says nothing in the identity", body: entry, env: rotated, want: assert.Equal},
		{
			name: "a changed setting",
			env:  buildEnv(),
			want: assert.NotEqual,
			body: "exporters:\n  e: {kind: webhook, endpointUrl: {fromEnv: URL}, secret: {fromEnv: SECRET}, meta: {a: b}}\n",
		},
	}

	base := identityOf(t, entry, buildEnv())

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := identityOf(t, tt.body, tt.env)

			tt.want(t, base, got)
		})
	}
}

func TestBuilder_IdentityFollowsTheConnection(t *testing.T) {
	t.Parallel()

	cfg, opts := parse(t, "exporters:\n  e: {kind: sqs, connection: sqsc}\n")
	fac := connectionFactory(t, cfg, opts)
	builder := events.Builder{Factory: fac, Secrets: opts}

	first, err := builder.Exporters(context.Background(), events.SpecsFrom(cfg))
	require.NoError(t, err)

	again, err := builder.Exporters(context.Background(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	assert.Equal(t, first[0].Identity, again[0].Identity)

	// the connection changes (another endpoint): the factory builds it again, so the exporter has to be rebuilt
	conn := cfg.Connections[connSQS]
	conn.SQS.Endpoint = "http://127.0.0.1:9999"
	cfg.Connections[connSQS] = conn

	require.NoError(t, fac.Replace(connectionFactorySpecs(t, cfg, opts)))

	changed, err := builder.Exporters(context.Background(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	assert.NotEqual(t, first[0].Identity, changed[0].Identity)
}

func TestErrors(t *testing.T) {
	t.Parallel()

	err := &events.EntryError{Resource: "exporters", Index: 3, Name: "x", Err: events.ErrUnknownKind}

	assert.Equal(t, `exporters[3] "x": events: unknown kind`, err.Error())
	require.ErrorIs(t, err, events.ErrUnknownKind)
}

// TestBuilder_DefaultsOfVersion1 checks the defaults of a spec that did not go through the loader: they are those
// of version 1.
func TestBuilder_DefaultsOfVersion1(t *testing.T) {
	t.Parallel()

	defaults := exporterDefaults()
	specs := events.Specs{
		Exporters: map[string]bootstrap.Exporter{"e": {Kind: bootstrap.ExporterFile, OutputDir: "/o"}},
	}

	built, err := events.Builder{}.Exporters(context.Background(), specs)
	require.NoError(t, err)

	assert.Equal(t, &fileexporter.Exporter{
		Format: defaults.Format, OutputDir: "/o", Filename: defaults.FileName, CsvTemplate: defaults.CsvFormat,
		ParquetCompressionCodec: defaults.ParquetCompressionCodec,
	}, built[0].Inner.Reveal())
	assert.Equal(t, defaults.FlushInterval, built[0].Config.FlushInterval)
	assert.Equal(t, defaults.MaxEventInMemory, built[0].Config.MaxEventInMemory)
}

// TestBuilder_TemplatesOfTheEventType checks that a template that does not parse, or that reads a field the events of
// the exporter do not have, is rejected when the exporter is built, with an error that names the entry and the setting.
func TestBuilder_TemplatesOfTheEventType(t *testing.T) {
	t.Parallel()

	csv := func(kind string) func(eventType, text string) bootstrap.Exporter {
		return func(eventType, text string) bootstrap.Exporter {
			return bootstrap.Exporter{Kind: kind, EventType: eventType, CsvTemplate: text}
		}
	}

	templated := []struct {
		with    func(eventType, text string) bootstrap.Exporter
		kind    string
		setting string
	}{
		{csv(bootstrap.ExporterFile), kindFile, csvSetting},
		{csv(bootstrap.ExporterS3), bootstrap.ExporterS3, csvSetting},
		{csv(bootstrap.ExporterGoogleStorage), bootstrap.ExporterGoogleStorage, csvSetting},
		{csv(bootstrap.ExporterAzure), bootstrap.ExporterAzure, csvSetting},
		{func(eventType, text string) bootstrap.Exporter {
			return bootstrap.Exporter{Kind: bootstrap.ExporterLog, EventType: eventType, LogFormat: text}
		}, bootstrap.ExporterLog, logSetting},
	}

	cases := []struct {
		name      string
		eventType string
		text      string
	}{
		{
			name:      "a tracking exporter reading a feature field",
			eventType: events.EventTypeTracking,
			text:      featureOnlyField,
		},
		{
			name:      "a feature exporter reading a field no event has",
			eventType: events.EventTypeFeature,
			text:      noSuchField,
		},
		{
			name:      "a tracking exporter reading a field no event has",
			eventType: events.EventTypeTracking,
			text:      noSuchField,
		},
		{name: "a template that does not parse", eventType: "", text: brokenTemplate},
	}

	for _, kind := range templated {
		for _, tt := range cases {
			t.Run(kind.kind+", "+tt.name, func(t *testing.T) {
				t.Parallel()

				specs := events.Specs{Exporters: map[string]bootstrap.Exporter{"bad": kind.with(tt.eventType, tt.text)}}

				built, err := events.Builder{}.Exporters(context.Background(), specs)
				require.ErrorIs(t, err, events.ErrInvalidSettings)
				assert.Nil(t, built)
				assert.Contains(t, err.Error(), `exporters[0] "bad"`)
				assert.Contains(t, err.Error(), kind.setting)
			})
		}
	}
}

// TestBuilder_TemplatesAreCheckedStatically pins the rule of the check: the template is parsed and its references to
// the event are resolved against the type of the event, never executed. A reference is checked where the dot is the
// event (the main template, the condition of an if, the pipeline and the else branch of if, with and range, and after
// $); the body of a with or a range has another dot, and what cannot be resolved is accepted.
func TestBuilder_TemplatesAreCheckedStatically(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		eventType string
		text      string
		wantErr   bool
	}{
		{
			name:      "valid on real data, fails on an empty event",
			eventType: events.EventTypeFeature,
			text:      "{{ slice .UserKey 1 }}",
		},
		{name: "the same for a tracking event", eventType: events.EventTypeTracking, text: "{{ slice .UserKey 1 }}"},
		{name: "a map index", eventType: events.EventTypeTracking, text: `{{ index .TrackingDetails "value" }}`},
		{name: "a method of the event", eventType: events.EventTypeFeature, text: "{{ .GetKey}};{{ .FormattedDate}}"},
		{
			name:      "a field of the event after $",
			eventType: events.EventTypeFeature,
			text:      "{{ with .Metadata }}{{ $.Key }}{{ end }}",
		},
		{
			name: "a valid field in each branch", eventType: events.EventTypeFeature,
			text: "{{ if .Default }}{{ .Variation }}{{ else }}{{ .Value }}{{ end }}",
		},
		{
			name: "an unknown field in a branch the empty event does not take", eventType: events.EventTypeFeature,
			text: "{{ if .UserKey }}{{ .NoSuchField }}{{ end }}", wantErr: true,
		},
		{
			name: "an unknown field in an else branch", eventType: events.EventTypeFeature,
			text: "{{ if .Default }}{{ .Key }}{{ else }}{{ .NoSuchField }}{{ end }}", wantErr: true,
		},
		{
			name: "an unknown field in the condition of an if", eventType: events.EventTypeTracking,
			text: "{{ if .Value }}x{{ end }}", wantErr: true,
		},
		{
			name: "an unknown field in the pipeline of a with", eventType: events.EventTypeFeature,
			text: "{{ with .NoSuchField }}x{{ end }}", wantErr: true,
		},
		{
			name: "an unknown field in the else branch of a with", eventType: events.EventTypeFeature,
			text: "{{ with .Metadata }}x{{ else }}{{ .NoSuchField }}{{ end }}", wantErr: true,
		},
		{
			name: "an unknown field after the root variable inside a with", eventType: events.EventTypeFeature,
			text: "{{ with .Metadata }}{{ $.NoSuchField }}{{ end }}", wantErr: true,
		},
		{
			name:      "a field after with is the field of the value of the pipeline: not checked",
			eventType: events.EventTypeFeature, text: "{{ with .Metadata }}{{ .AnythingAtAll }}{{ end }}",
		},
		{
			name:      "a field after range is the field of the element: not checked",
			eventType: events.EventTypeFeature, text: "{{ range .Metadata }}{{ .AnythingAtAll }}{{ end }}",
		},
		{
			name:      "a variable is not resolved",
			eventType: events.EventTypeFeature,
			text:      "{{ $x := .Key }}{{ $x.Anything }}",
		},
		{name: "a template that does not parse", eventType: events.EventTypeFeature, text: "{{ .Key", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			specs := events.Specs{Exporters: map[string]bootstrap.Exporter{"a": {
				Kind: bootstrap.ExporterFile, OutputDir: t.TempDir(), EventType: tt.eventType, CsvTemplate: tt.text,
			}}}

			built, err := events.Builder{}.Exporters(context.Background(), specs)
			if tt.wantErr {
				require.ErrorIs(t, err, events.ErrInvalidSettings)
				assert.Contains(t, err.Error(), `exporters[0] "a"`)
				assert.Contains(t, err.Error(), "csvTemplate")

				return
			}

			require.NoError(t, err)
			assert.Len(t, built, 1)
		})
	}
}

// A header set twice under names that differ only in case is refused at build time, and the error names the header.
func TestBuilder_HeaderSetTwiceNamesTheHeader(t *testing.T) {
	t.Parallel()

	const headers = "headers: {x-a: {fromEnv: HDR}, X-A: {fromEnv: HDR}}}\n"

	tests := []struct {
		build func(b events.Builder, specs events.Specs) error
		name  string
		body  string
		want  string
	}{
		{
			name: "webhook exporter",
			body: "exporters:\n  e: {kind: webhook, endpointUrl: {fromEnv: URL}, " + headers,
			want: `"X-A"`,
			build: func(b events.Builder, specs events.Specs) error {
				_, err := b.Exporters(context.Background(), specs)
				if err != nil {
					return fmt.Errorf("build exporters: %w", err)
				}

				return nil
			},
		},
		{
			name: "webhook notifier",
			body: "notifiers:\n  n: {kind: webhook, endpointUrl: {fromEnv: URL}, " + headers,
			want: `"X-A"`,
			build: func(b events.Builder, specs events.Specs) error {
				_, err := b.Notifiers(context.Background(), specs)
				if err != nil {
					return fmt.Errorf("build notifiers: %w", err)
				}

				return nil
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, opts := parse(t, tt.body)

			err := tt.build(events.Builder{Secrets: opts}, events.SpecsFrom(cfg))
			require.ErrorIs(t, err, events.ErrInvalidSettings)
			assert.Contains(t, err.Error(), tt.want)
		})
	}
}
