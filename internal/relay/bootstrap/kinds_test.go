package bootstrap_test

import (
	"cmp"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
)

const (
	pathExporterBucket    = "exporters.e.bucket"
	pathExporterEventType = "exporters.e.eventType"
)

const kindConns = `version: 2
connections:
  s: {type: s3, region: r, bucket: b}
  nobucket: {type: s3, region: r}
  k: {type: kinesis}
  ks: {type: kinesis, stream: st}
  q: {type: sqs}
  qq: {type: sqs, queueUrl: "https://sqs.example/q"}
  w: {type: redshift}
  v: {type: valkey, addresses: ["localhost:6379"]}
  r: {type: redis, addresses: ["localhost:6379"]}
`

func TestExporterKinds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		body     string
		wantErr  error
		wantPath string
	}{
		{name: "file", body: "kind: file\n    outputDir: /tmp/x"},
		{
			name: "file with format",
			body: "kind: file\n    outputDir: /tmp/x\n    format: csv\n    csvTemplate: '{{.Kind}}'",
		},
		{
			name:     "file with bad format",
			body:     "kind: file\n    outputDir: /tmp/x\n    format: xml",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "exporters.e.format",
		},
		{
			name: "webhook",
			body: "kind: webhook\n    endpointUrl: {fromEnv: U}\n    secret: {fromEnv: S}\n    headers: {A: {fromEnv: H}}",
		},
		{
			name:     "webhook without url",
			body:     "kind: webhook",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: "exporters.e.endpointUrl",
		},
		{
			name:     "webhook inline header",
			body:     "kind: webhook\n    endpointUrl: {fromEnv: U}\n    headers: {A: x}",
			wantErr:  bootstrap.ErrInlineSecret,
			wantPath: "exporters.e.headers.A",
		},
		{name: "log", body: "kind: log\n    logFormat: x"},
		{name: "s3", body: "kind: s3\n    connection: s\n    path: p/"},
		{
			name:     "s3 connection without bucket",
			body:     "kind: s3\n    connection: nobucket",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: pathExporterConn,
		},
		{
			name:     "s3 without connection",
			body:     "kind: s3",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: pathExporterConn,
		},
		{name: "kinesis stream on the exporter", body: "kind: kinesis\n    connection: k\n    streamName: x"},
		{name: "kinesis stream on the connection", body: "kind: kinesis\n    connection: ks"},
		{
			name:     "kinesis without stream",
			body:     "kind: kinesis\n    connection: k",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: "exporters.e.streamName",
		},
		{name: "googleStorage", body: "kind: googleStorage\n    bucket: b\n    googleCredentials: {fromFile: /c.json}"},
		{
			name:     "googleStorage without bucket",
			body:     "kind: googleStorage",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: pathExporterBucket,
		},
		{name: "sqs queue on the exporter", body: "kind: sqs\n    connection: q\n    queueUrl: https://sqs.example/q"},
		{name: "sqs queue on the connection", body: "kind: sqs\n    connection: qq"},
		{
			name:     "sqs without queue",
			body:     "kind: sqs\n    connection: q",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: "exporters.e.queueUrl",
		},
		{name: tcKafka, body: "kind: kafka\n    kafka: {topic: t, addresses: [a:9092]}"},
		{
			name:     "kafka without topic",
			body:     "kind: kafka\n    kafka: {addresses: [a:9092]}",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: "exporters.e.kafka",
		},
		{name: "pubsub", body: "kind: pubsub\n    projectId: p\n    topic: t"},
		{
			name:     "pubsub without topic",
			body:     "kind: pubsub\n    projectId: p",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: "exporters.e.topic",
		},
		{name: "bigquery", body: "kind: bigquery\n    projectId: p\n    datasetId: d\n    tableName: t"},
		{
			name:     "bigquery without dataset",
			body:     "kind: bigquery\n    projectId: p",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: "exporters.e.datasetId",
		},
		{
			name: "redshift cluster",
			body: "kind: redshift\n    connection: w\n    database: d\n" +
				"    clusterIdentifier: c\n    dbUser: u\n    autoMigrate: true",
		},
		{
			name:     "redshift workgroup with dbUser",
			body:     "kind: redshift\n    connection: w\n    database: d\n    workgroupName: g\n    dbUser: u",
			wantErr:  bootstrap.ErrNotAllowed,
			wantPath: "exporters.e.dbUser",
		},
		{
			name: "redshift dbUser and secretArn",
			body: "kind: redshift\n    connection: w\n    database: d\n" +
				"    clusterIdentifier: c\n    dbUser: u\n    secretArn: a",
			wantErr:  bootstrap.ErrNotAllowed,
			wantPath: "exporters.e.dbUser",
		},
		{
			name:     "redshift bad table",
			body:     "kind: redshift\n    connection: w\n    database: d\n    clusterIdentifier: c\n    tableName: 'a;b'",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "exporters.e.tableName",
		},
		{
			name:     "redshift without database",
			body:     "kind: redshift\n    connection: w\n    clusterIdentifier: c",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: "exporters.e.database",
		},
		{
			name: "azure",
			body: "kind: azureBlobStorage\n    accountName: a\n    accountKey: {fromEnv: K}\n    container: c",
		},
		{
			name:     "azure without container",
			body:     "kind: azureBlobStorage\n    accountName: a",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: "exporters.e.container",
		},
		{
			name: "valkey usage with every setting",
			body: "kind: valkey\n    connection: v\n    eventType: usage\n    keyPrefix: my:usage\n" +
				"    hourlyRetention: 24h\n    dailyRetention: 720h\n    flushInterval: 30s",
		},
		{name: "valkey usage with defaults", body: "kind: valkey\n    connection: v\n    eventType: usage"},
		{
			name: "valkey usage with hourly buckets off",
			body: "kind: valkey\n    connection: v\n    eventType: usage\n    hourlyBuckets: false",
		},
		{
			name:     "valkey without event type",
			body:     "kind: valkey\n    connection: v",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathExporterEventType,
		},
		{
			name:     "valkey with feature events",
			body:     "kind: valkey\n    connection: v\n    eventType: feature",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathExporterEventType,
		},
		{
			name:     "valkey with tracking events",
			body:     "kind: valkey\n    connection: v\n    eventType: tracking",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathExporterEventType,
		},
		{
			name:     "valkey without connection",
			body:     "kind: valkey\n    eventType: usage",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: pathExporterConn,
		},
		{
			name:     "valkey with an unknown connection",
			body:     "kind: valkey\n    connection: nope\n    eventType: usage",
			wantErr:  bootstrap.ErrDanglingReference,
			wantPath: pathExporterConn,
		},
		{
			name:     "valkey with a redis connection",
			body:     "kind: valkey\n    connection: r\n    eventType: usage",
			wantErr:  bootstrap.ErrWrongConnectionType,
			wantPath: pathExporterConn,
		},
		{
			name:     "valkey with a brace in the prefix",
			body:     "kind: valkey\n    connection: v\n    eventType: usage\n    keyPrefix: 'a{b'",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "exporters.e.keyPrefix",
		},
		{
			name:     "valkey with a negative retention",
			body:     "kind: valkey\n    connection: v\n    eventType: usage\n    dailyRetention: -1h",
			wantErr:  bootstrap.ErrInvalidDuration,
			wantPath: "exporters.e.dailyRetention",
		},
		{
			name:     "valkey with a zero retention",
			body:     "kind: valkey\n    connection: v\n    eventType: usage\n    hourlyRetention: 0s",
			wantErr:  bootstrap.ErrInvalidDuration,
			wantPath: "exporters.e.hourlyRetention",
		},
		{
			name: "valkey with last-use retention 0s never prunes",
			body: "kind: valkey\n    connection: v\n    eventType: usage\n    lastUsedRetention: 0s",
		},
		{
			name: "valkey with last-use retention 0 never prunes",
			body: "kind: valkey\n    connection: v\n    eventType: usage\n    lastUsedRetention: \"0\"",
		},
		{
			name: "valkey with a last-use retention",
			body: "kind: valkey\n    connection: v\n    eventType: usage\n    lastUsedRetention: 2160h",
		},
		{
			name:     "valkey with a negative last-use retention",
			body:     "kind: valkey\n    connection: v\n    eventType: usage\n    lastUsedRetention: -1h",
			wantErr:  bootstrap.ErrInvalidDuration,
			wantPath: "exporters.e.lastUsedRetention",
		},
		{
			name:     "valkey with both bucket kinds off",
			body:     "kind: valkey\n    connection: v\n    eventType: usage\n    hourlyBuckets: false\n    dailyBuckets: false",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: pathExporter,
		},
		{
			name:     "valkey with a key of another kind",
			body:     "kind: valkey\n    connection: v\n    eventType: usage\n    bucket: b",
			wantErr:  bootstrap.ErrNotAllowed,
			wantPath: pathExporterBucket,
		},
		{
			name: "opentelemetry",
			body: "kind: opentelemetry\n    tracerName: t\n    flushInterval: 10s\n    maxEventInMemory: 5",
		},
		{name: "no kind", body: "meta: {a: b}", wantErr: bootstrap.ErrMissingValue, wantPath: "exporters.e.kind"},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			doc := kindConns + "exporters:\n  e:\n    " + tcase.body + "\n"

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			if tcase.wantErr == nil {
				require.NoError(t, err)

				got := cfg.Exporters["e"]
				assert.Equal(t, bodyValue(tcase.body, tcKind), got.Kind)
				assert.Equal(t, bodyValue(tcase.body, tcConnection), got.Connection)
				assert.Equal(t, cmp.Or(bodyValue(tcase.body, "flushInterval"), tc60S), got.FlushInterval.String())

				wantEvents := bootstrap.DefaultMaxEvents
				if explicit := bodyValue(tcase.body, "maxEventInMemory"); explicit != "" {
					//nolint:errcheck // test helper parses controlled fixture input
					wantEvents, _ = strconv.Atoi(explicit)
				}

				assert.Equal(t, wantEvents, *got.MaxEventInMemory)

				return
			}

			require.NotNil(t, findError(t, err, tcase.wantErr, tcase.wantPath))
		})
	}
}

func TestExporterKinds_AzureValidation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr  error
		name     string
		body     string
		wantPath string
		wantCont string
		wantAcct string
	}{
		{
			name:     "azure reserved container $web",
			body:     "kind: azureBlobStorage\n    accountName: a\n    container: $web",
			wantCont: "$web",
			wantAcct: "a",
		},
		{
			name:     "azure invalid container",
			body:     "kind: azureBlobStorage\n    accountName: a\n    container: c/../x",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "exporters.e.container",
		},
		{
			name:     "azure invalid account name",
			body:     "kind: azureBlobStorage\n    accountName: acct.evil\n    container: c",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: "exporters.e.accountName",
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			doc := kindConns + "exporters:\n  e:\n    " + tcase.body + "\n"

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			if tcase.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, tcase.wantCont, cfg.Exporters["e"].Container)
				assert.Equal(t, tcase.wantAcct, cfg.Exporters["e"].AccountName)

				return
			}

			require.NotNil(t, findError(t, err, tcase.wantErr, tcase.wantPath))
		})
	}
}

func TestNotifierKinds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		body    string
	}{
		{name: "slack", body: "kind: slack\n    webhookUrl: {fromEnv: U}"},
		{name: "teams", body: "kind: microsoftteams\n    webhookUrl: {fromEnv: U}"},
		{name: "discord", body: "kind: discord\n    webhookUrl: {fromEnv: U}\n    meta: {a: b}"},
		{name: "webhook", body: "kind: webhook\n    endpointUrl: {fromEnv: U}\n    headers: {A: {fromEnv: H}}"},
		{
			name:    "slack inline",
			body:    "kind: slack\n    webhookUrl: https://hooks.example/x",
			wantErr: bootstrap.ErrInlineSecret,
		},
		{
			name:    "slack with endpointUrl",
			body:    "kind: slack\n    webhookUrl: {fromEnv: U}\n    endpointUrl: {fromEnv: U}",
			wantErr: bootstrap.ErrNotAllowed,
		},
		{name: "no kind", body: "meta: {a: b}", wantErr: bootstrap.ErrMissingValue},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			doc := "version: 2\nnotifiers:\n  n:\n    " + tcase.body + "\n"

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			if tcase.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, bodyValue(tcase.body, tcKind), cfg.Notifiers["n"].Kind)

				return
			}

			require.ErrorIs(t, err, tcase.wantErr)
		})
	}
}

func TestConnectionTypes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		body     string
		wantType string
	}{
		{name: "s3", body: "{type: s3, region: r, bucket: b}", wantType: bootstrap.TypeS3},
		{name: "kinesis", body: "{type: kinesis, stream: s}", wantType: bootstrap.TypeKinesis},
		{name: "sqs", body: "{type: sqs}", wantType: bootstrap.TypeSQS},
		{name: "redshift", body: "{type: redshift, region: eu-west-1}", wantType: bootstrap.TypeRedshift},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse(
				[]byte("version: 2\nconnections:\n  c: "+tcase.body+"\n"),
				nil,
				options(nil, nil, false),
			)
			require.NoError(t, err)
			assert.Equal(t, tcase.wantType, cfg.Connections["c"].Type())

			asYAML, err := yaml.Marshal(cfg.Connections["c"])
			require.NoError(t, err)
			assert.Contains(t, string(asYAML), "type: "+tcase.wantType)
		})
	}

	assert.Empty(t, bootstrap.Connection{}.Type())
}

func TestAdminKeyChecks(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		keys     string
		wantErr  error
		wantMsg  string
		wantKeys int
	}{
		{
			name:    "duplicate plain key",
			keys:    "[k1, k1]",
			wantErr: bootstrap.ErrDuplicateKey,
			wantMsg: "auth.adminKeys[1]",
		},
		{name: "duplicate reference", keys: "[{fromEnv: A}, {fromEnv: A}]", wantErr: bootstrap.ErrDuplicateKey},
		{name: "same text, different source", keys: "[{fromEnv: A}, {fromFile: A}]", wantKeys: 2},
		{name: "empty key", keys: "['']", wantErr: bootstrap.ErrMissingValue},
		{name: "null key", keys: "[~]", wantErr: bootstrap.ErrMissingValue},
		{name: "bad variable name", keys: "[{fromEnv: 'a b'}]", wantErr: bootstrap.ErrInvalidSecret},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			doc := fmt.Sprintf("version: 2\nauth:\n  adminKeys: %s\n", tcase.keys)

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			if tcase.wantErr == nil {
				require.NoError(t, err)
				assert.Len(t, cfg.Auth.AdminKeys, tcase.wantKeys)

				return
			}

			require.ErrorIs(t, err, tcase.wantErr)
			assert.Contains(t, err.Error(), tcase.wantMsg)
		})
	}
}

func TestErrorFormat(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		err  *bootstrap.Error
		want string
	}{
		{
			name: "path and line",
			err:  &bootstrap.Error{Path: "a.b", Line: 3, Err: bootstrap.ErrUnknownKey, Detail: "x"},
			want: "a.b (line 3): unknown key: x",
		},
		{
			name: "path only",
			err:  &bootstrap.Error{Path: "a", Err: bootstrap.ErrMissingValue},
			want: "a: required value missing",
		},
		{name: "line only", err: &bootstrap.Error{Line: 2, Err: bootstrap.ErrSyntax}, want: "line 2: invalid YAML"},
		{name: "neither", err: &bootstrap.Error{Err: bootstrap.ErrSyntax, Detail: "d"}, want: "invalid YAML: d"},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tcase.want, tcase.err.Error())
		})
	}
}

func TestDurationString(t *testing.T) {
	t.Parallel()

	var durations struct {
		A bootstrap.Duration `yaml:"a"`
		B bootstrap.Duration `yaml:"b"`
	}

	require.NoError(t, yaml.Unmarshal([]byte("a: 1m\nb: 1500ms\n"), &durations))
	assert.Equal(t, tc60S, durations.A.String())
	assert.Equal(t, "1.5s", durations.B.String())

	text, err := durations.A.MarshalText()
	require.NoError(t, err)
	assert.Equal(t, tc60S, string(text))
}

func TestSecretRedaction(t *testing.T) {
	t.Parallel()

	const sentinel = "SENTINEL-inline"

	sec := secretOf(t, sentinel)

	text, err := sec.MarshalText()
	require.NoError(t, err)

	asJSON, err := sec.MarshalJSON()
	require.NoError(t, err)

	tests := []struct {
		name string
		got  string
	}{
		{name: "String", got: sec.String()},
		{name: "GoString", got: sec.GoString()},
		{name: "%v", got: sec.String()},
		{name: fmtPlus, got: fmt.Sprintf(fmtPlus, sec)},
		{name: fmtGo, got: fmt.Sprintf(fmtGo, sec)},
		{name: "MarshalText", got: string(text)},
		{name: "MarshalJSON", got: string(asJSON)},
		{name: "LogValue", got: sec.LogValue().String()},
		{name: "resolved GoString", got: secret.Secret{}.GoString()},
		{name: "resolved LogValue", got: secret.Secret{}.LogValue().String()},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			assert.Contains(t, tcase.got, bootstrap.RedactedValue)
			assert.NotContains(t, tcase.got, sentinel)
		})
	}
}

// bodyValue returns the value of a top-level "key: value" line of a test body, or "".
func bodyValue(body, key string) string {
	for line := range strings.SplitSeq(body, "\n") {
		if value, found := strings.CutPrefix(strings.TrimSpace(line), key+": "); found {
			return value
		}
	}

	return ""
}

// TestExporterKinds_LastUsedRetentionValue: unset stays nil (the exporter takes its default), and 0 is a value of its
// own that never prunes.
func TestExporterKinds_LastUsedRetentionValue(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want *bootstrap.Retention
		name string
		line string
	}{
		{name: "absent from the file", line: ""},
		{name: "zero seconds", line: "\n    lastUsedRetention: 0s", want: new(bootstrap.Retention)},
		{name: "bare zero", line: "\n    lastUsedRetention: \"0\"", want: new(bootstrap.Retention)},
		{name: "days", line: "\n    lastUsedRetention: 48h", want: new(bootstrap.Retention(48 * time.Hour))},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			doc := kindConns + "exporters:\n  e:\n    kind: valkey\n    connection: v\n    eventType: usage" + tcase.line + "\n"

			cfg, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			require.NoError(t, err)
			assert.Equal(t, tcase.want, cfg.Exporters["e"].LastUsedRetention)
		})
	}
}

// TestExporterKinds_ValkeyFaultOrder pins the order and the text of the errors of a valkey entry with several faults:
// eventType, then keyPrefix, then the buckets (path and detail, which is what an operator reads).
func TestExporterKinds_ValkeyFaultOrder(t *testing.T) {
	t.Parallel()

	const (
		eventType = "exporters.e.eventType: a valkey exporter takes usage records only: set eventType: usage"
		prefix    = "exporters.e.keyPrefix: must not contain { or }"
		buckets   = "exporters.e: hourlyBuckets and dailyBuckets cannot both be false"
	)

	tests := []struct {
		name      string
		body      string
		wantTexts []string
	}{
		{
			name:      "event type and prefix",
			body:      "eventType: feature\n    keyPrefix: 'a{b'",
			wantTexts: []string{eventType, prefix},
		},
		{
			name:      "prefix and buckets",
			body:      "eventType: usage\n    keyPrefix: 'a{b'\n    hourlyBuckets: false\n    dailyBuckets: false",
			wantTexts: []string{prefix, buckets},
		},
		{
			name:      "all three",
			body:      "eventType: feature\n    keyPrefix: 'a}'\n    hourlyBuckets: false\n    dailyBuckets: false",
			wantTexts: []string{eventType, prefix, buckets},
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			doc := kindConns + "exporters:\n  e:\n    kind: valkey\n    connection: v\n    " + tcase.body + "\n"

			_, err := bootstrap.Parse([]byte(doc), nil, options(nil, nil, false))
			require.Error(t, err)

			var got []string

			for _, pe := range pathErrors(err) {
				require.ErrorIs(t, pe, bootstrap.ErrInvalidValue)
				got = append(got, pe.Path+": "+pe.Detail)
			}

			assert.Equal(t, tcase.wantTexts, got)
		})
	}
}
