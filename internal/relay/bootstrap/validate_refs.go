package bootstrap

import (
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/blackbirdworks/semaphore/pkgs/storename"
)

// maxUsageTablePrefix is the longest tableName of a postgresql usage exporter: the longer suffix, _buckets, must fit in
// a PostgreSQL name.
const maxUsageTablePrefix = storename.MaxPostgresIdentifier - len("_buckets")

// maxUsageCollectionPrefix is the longest keyPrefix of a mongodb usage exporter: the longer suffix, _buckets, and the
// longest database name must make a namespace that MongoDB accepts.
const maxUsageCollectionPrefix = storename.MaxMongoNamespace - storename.MaxMongoDatabase - 1 - len("_buckets")

// The paths of the settings of the event accelerator.
const (
	pathAccelerator   = "flagSets.eventAccelerator"
	pathAccelInterval = pathAccelerator + ".minInterval"
)

// The keys of the retry of an exporter that the schema names.
const (
	keyInitialBackoff = "initialBackoff"
	keyMaxBackoff     = "maxBackoff"
)

// keyOnlyTypes names the connection types that cannot be listed: the text of the two refusals below.
const keyOnlyTypes = "http, github, gitlab, bitbucket, kubernetesConfigMap, mongodb, postgresql or dynamodb"

// errKeyKind is why a connection that lists takes no key.
const errKeyKind = "connection %q is not of type " + keyOnlyTypes + ": use prefix"

// errHTTPPrefix is why a connection that cannot be listed (see keyOnlyTypes) takes no prefix.
const errHTTPPrefix = "connection %q is of type " + keyOnlyTypes + ": it cannot be listed, so name the file with key"

// maxRedisKeyBytes is the longest key or prefix that the redis store reads (storekit.MaxCloudKeyBytes).
const maxRedisKeyBytes = 1024

type exporterSpec struct {
	connType string
	allowed  []string
}

// commonExporterKeys returns the keys that are valid for every exporter kind.
func commonExporterKeys() []string {
	return []string{
		keyKind,
		keyMeta,
		"flushInterval",
		"maxEventInMemory",
		"eventType",
		"overflowPolicy",
		"blockTimeout",
		"maxBytes",
		"drainTimeout",
		"retry",
	}
}

// exporterKind returns the keys of an exporter kind and the connection type it needs.
func exporterKind(kind string) (exporterSpec, bool) {
	formats := []string{"filename", "csvTemplate", keyFormat, "parquetCompressionCodec", keyPath}

	switch kind {
	case ExporterFile:
		return exporterSpec{allowed: append([]string{"outputDir"}, formats[:4]...)}, true
	case ExporterWebhook:
		return exporterSpec{allowed: []string{keyEndpointURL, keyMasked, "headers"}}, true
	case ExporterLog:
		return exporterSpec{allowed: []string{"logFormat"}}, true
	case ExporterS3:
		return exporterSpec{connType: TypeS3, allowed: append([]string{keyConnection}, formats...)}, true
	case ExporterKinesis:
		return exporterSpec{
			connType: TypeKinesis, allowed: []string{keyConnection, "streamArn", "streamName", keyFormat},
		}, true
	case ExporterGoogleStorage:
		return exporterSpec{allowed: append([]string{keyBucket, keyGoogleCredentials}, formats...)}, true
	case ExporterSQS:
		return exporterSpec{connType: TypeSQS, allowed: []string{keyConnection, "queueUrl", keyFormat}}, true
	default:
		return exporterKindCloud(kind)
	}
}

// exporterKindCloud is the second half of [exporterKind].
func exporterKindCloud(kind string) (exporterSpec, bool) {
	formats := []string{"filename", "csvTemplate", keyFormat, "parquetCompressionCodec", keyPath}

	switch kind {
	case ExporterKafka:
		return exporterSpec{allowed: []string{keyKafka, keyFormat}}, true
	case ExporterPubSub:
		return exporterSpec{allowed: []string{keyProjectID, "topic", keyGoogleCredentials}}, true
	case ExporterBigQuery:
		return exporterSpec{
			allowed: []string{keyProjectID, "datasetId", keyTableName, keyGoogleCredentials, "autoMigrate"},
		}, true
	case ExporterRedshift:
		return exporterSpec{connType: TypeRedshift, allowed: []string{keyConnection, "database", "clusterIdentifier",
			"workgroupName", "dbUser", "secretArn", keyTableName, "autoMigrate"}}, true
	case ExporterAzure:
		return exporterSpec{allowed: append([]string{keyAccountName, "accountKey", keyContainer}, formats...)}, true
	case ExporterOTel:
		return exporterSpec{allowed: []string{"tracerName"}}, true
	case ExporterValkey:
		return exporterSpec{connType: TypeValkey, allowed: append(usageExporterKeys(), keyReadConnection)}, true
	case ExporterRedis:
		return exporterSpec{connType: TypeRedis, allowed: append(usageExporterKeys(), keyReadConnection)}, true
	case ExporterPostgreSQL:
		return tableUsageSpec(TypePostgreSQL), true
	case ExporterMongoDB:
		return exporterSpec{connType: TypeMongoDB, allowed: append(usageExporterKeys(), keyDatabase)}, true
	case ExporterDynamoDB:
		spec := tableUsageSpec(TypeDynamoDB)
		spec.allowed = append(spec.allowed, "rollUp")

		return spec, true
	}

	return exporterSpec{}, false
}

// tableUsageSpec is the spec of a usage exporter that names a table (postgresql, dynamodb) on a connection of its type.
func tableUsageSpec(connType string) exporterSpec {
	return exporterSpec{connType: connType, allowed: []string{
		keyConnection, keyTableName, "hourlyRetention", "dailyRetention", "lastUsedRetention", "hourlyBuckets",
		"dailyBuckets",
	}}
}

// validUsageTablePrefix reports whether name is a table prefix that the postgresql usage exporter accepts.
func validUsageTablePrefix(name string) bool {
	return len(name) <= maxUsageTablePrefix && storename.ValidPostgresIdentifier(name+"_buckets")
}

// usageExporterKeys are the keys of an exporter of usage counters in a keyed store (valkey, redis).
func usageExporterKeys() []string {
	return []string{
		keyConnection, "keyPrefix", "hourlyRetention", "dailyRetention", "lastUsedRetention", "hourlyBuckets",
		"dailyBuckets",
	}
}

// otherStoreKind is the kind of usage exporter that takes the connection when a valkey or redis exporter names the
// connection of the other one: it tells the user which kind to write, instead of "not of type".
func otherStoreKind(kind, connType string) (string, bool) {
	switch {
	case kind == ExporterValkey && connType == TypeRedis:
		return ExporterRedis, true
	case kind == ExporterRedis && connType == TypeValkey:
		return ExporterValkey, true
	}

	return "", false
}

// connectionRef checks a reference to a connection by name and returns the connection.
func (v *validator) connectionRef(path, name string, wantTypes ...string) (Connection, bool) {
	if name == "" {
		v.failf(path, ErrMissingValue, "name a connection of type %s", strings.Join(wantTypes, " or "))

		return Connection{}, false
	}

	conn, ok := v.cfg.Connections[name]
	if !ok {
		v.failf(path, ErrDanglingReference, "no connection is named %q", name)

		return Connection{}, false
	}

	if !slices.Contains(wantTypes, conn.Type()) {
		v.failf(path, ErrWrongConnectionType, "connection %q is not of type %s", name, strings.Join(wantTypes, " or "))

		return Connection{}, false
	}

	return conn, true
}

func (v *validator) exporter(path string, exp *Exporter) {
	spec, ok := exporterKind(exp.Kind)
	if !ok {
		if exp.Kind == "" {
			v.fail(path+".kind", ErrMissingValue)
		} else {
			v.failf(path+".kind", ErrUnknownType, "%q", exp.Kind)
		}

		return
	}

	v.allowed(path, reflect.ValueOf(*exp), append(commonExporterKeys(), spec.allowed...), nil)

	v.tagged(path, exp)

	v.httpURL(path+".queueUrl", exp.QueueURL)

	var conn Connection

	if spec.connType != "" {
		conn, _ = v.exporterConnection(path, exp, spec.connType)
	}

	v.exporterRequired(path, exp, conn)
}

// exporterConnection checks the connection of an exporter. A valkey exporter on a redis connection, and the other way
// round, is told which kind to use.
func (v *validator) exporterConnection(path string, exp *Exporter, connType string) (Connection, bool) {
	other, found := v.cfg.Connections[exp.Connection]

	use, hint := otherStoreKind(exp.Kind, other.Type())
	if found && hint {
		v.failf(path+".connection", ErrWrongConnectionType,
			"connection %q is of type %s: use kind: %s for it, or name a connection of type %s",
			exp.Connection, other.Type(), use, connType)

		return Connection{}, false
	}

	return v.connectionRef(path+".connection", exp.Connection, connType)
}

func (v *validator) require(path string, set bool, what string) {
	if !set {
		v.failf(path, ErrMissingValue, "%s", what)
	}
}

func (v *validator) exporterRequired(path string, exp *Exporter, conn Connection) {
	switch exp.Kind {
	case ExporterS3:
		if conn.S3 != nil {
			v.require(path+".connection", conn.S3.Bucket != "", "the connection sets no bucket")
		}
	case ExporterKinesis:
		stream := exp.StreamARN != "" || exp.StreamName != "" || (conn.Kinesis != nil && conn.Kinesis.Stream != "")
		v.require(path+".streamName", stream, "set streamName or streamArn here or stream on the connection")
	case ExporterGoogleStorage:
		v.require(path+".bucket", exp.Bucket != "", "")
	case ExporterSQS:
		queue := exp.QueueURL != "" || (conn.SQS != nil && conn.SQS.QueueURL != "")
		v.require(path+".queueUrl", queue, "set it here or on the connection")
	default:
		v.exporterRequiredCloud(path, exp)
	}
}

// exporterRequiredCloud is the second half of [validator.exporterRequired].
func (v *validator) exporterRequiredCloud(path string, exp *Exporter) {
	switch exp.Kind {
	case ExporterFile:
		v.require(path+".outputDir", exp.OutputDir != "", "")
	case ExporterWebhook:
		v.require(path+".endpointUrl", exp.EndpointURL.IsSet(), "")
	case ExporterKafka:
		v.require(path+".kafka", exp.Kafka != nil && exp.Kafka.Topic != "" && len(exp.Kafka.Addresses) > 0,
			"topic and addresses are required")
	case ExporterPubSub:
		v.require(path+".projectId", exp.ProjectID != "", "")
		v.require(path+".topic", exp.Topic != "", "")
	case ExporterBigQuery:
		v.require(path+".projectId", exp.ProjectID != "", "")
		v.require(path+".datasetId", exp.DatasetID != "", "")
	case ExporterRedshift:
		v.redshift(path, exp)
	case ExporterAzure:
		v.azureExporter(path, exp)
	case ExporterValkey:
		v.usageStoreExporter(path, "a valkey exporter", exp)
		v.readConnection(path, exp, TypeValkey)
	case ExporterRedis:
		v.usageStoreExporter(path, "a redis exporter", exp)
		v.readConnection(path, exp, TypeRedis)
	case ExporterPostgreSQL, ExporterMongoDB, ExporterDynamoDB:
		v.databaseExporter(path, exp)
	}
}

func (v *validator) azureExporter(path string, exp *Exporter) {
	v.require(path+".container", exp.Container != "", "")
	v.require(path+".accountName", exp.AccountName != "", "")

	if exp.Container != "" && !storename.ValidAzureContainer(exp.Container) {
		v.failf(path+".container", ErrInvalidValue,
			"expected an Azure container name of ASCII letters, digits or hyphens, not starting or ending with -")
	}

	if exp.AccountName != "" && !storename.ValidAzureAccountName(exp.AccountName) {
		v.failf(path+".accountName", ErrInvalidValue,
			"expected an Azure Storage account name of ASCII letters, digits or hyphens, "+
				"not starting or ending with -")
	}
}

// usageEventType checks that an exporter of usage counters takes usage records only.
func (v *validator) usageEventType(path, what string, exp *Exporter) {
	if exp.EventType != "usage" {
		v.failf(path+".eventType", ErrInvalidValue, "%s takes usage records only: set eventType: usage", what)
	}
}

// usageBuckets checks that at least one kind of bucket of an exporter of usage counters is on.
func (v *validator) usageBuckets(path string, exp *Exporter) {
	if exp.HourlyBuckets != nil && !*exp.HourlyBuckets && exp.DailyBuckets != nil && !*exp.DailyBuckets {
		v.failf(path, ErrInvalidValue, "hourlyBuckets and dailyBuckets cannot both be false")
	}
}

// readConnection checks the readConnection of a valkey or redis usage exporter: when set it names a connection of the
// same type as the connection of the exporter.
func (v *validator) readConnection(path string, exp *Exporter, connType string) {
	if exp.ReadConnection == "" {
		return
	}

	v.connectionRef(path+".readConnection", exp.ReadConnection, connType)
}

// usageStoreExporter checks the keys of a valkey or redis exporter, in the order they were reported before the kinds
// shared the checks: eventType, then the prefix (no brace: the hash tag of the keys is the flag set), then the buckets.
// A kind with its own keys calls the two shared checks around its own.
func (v *validator) usageStoreExporter(path, what string, exp *Exporter) {
	v.usageEventType(path, what, exp)

	if strings.ContainsAny(exp.KeyPrefix, "{}") {
		v.failf(path+".keyPrefix", ErrInvalidValue, "must not contain { or }")
	}

	v.usageBuckets(path, exp)
}

// postgresExporter checks the keys of a postgresql exporter: eventType, then the table name, then the buckets. The
// name is the start of two table names, which a PostgreSQL name holds only when the longer suffix fits.
func (v *validator) postgresExporter(path string, exp *Exporter) {
	v.usageEventType(path, "a postgresql exporter", exp)

	if exp.TableName != "" && !validUsageTablePrefix(exp.TableName) {
		v.failf(path+".tableName", ErrInvalidValue,
			"expected a PostgreSQL name of at most %d bytes (the tables are <tableName>_buckets and <tableName>_last)",
			maxUsageTablePrefix)
	}

	v.usageBuckets(path, exp)
}

// dynamoExporter checks the keys of a dynamodb exporter: eventType, then the table name (a DynamoDB table name), then
// the buckets.
func (v *validator) dynamoExporter(path string, exp *Exporter) {
	v.usageEventType(path, "a dynamodb exporter", exp)

	if exp.TableName != "" && !storename.ValidDynamoTable(exp.TableName) {
		v.failf(
			path+".tableName",
			ErrInvalidValue,
			"expected a DynamoDB table name: 3 to 255 characters of A-Z, a-z, 0-9, _, - and .",
		)
	}

	v.usageBuckets(path, exp)
}

// databaseExporter checks the keys of a usage exporter that writes to a database (postgresql, mongodb, dynamodb).
func (v *validator) databaseExporter(path string, exp *Exporter) {
	switch exp.Kind {
	case ExporterMongoDB:
		v.mongoExporter(path, exp)
	case ExporterDynamoDB:
		v.dynamoExporter(path, exp)
	default:
		v.postgresExporter(path, exp)
	}
}

// mongoExporter checks the keys of a mongodb exporter: eventType, then the database and the prefix of the collection
// names (a prefix of letters, digits and underscores), then the buckets.
func (v *validator) mongoExporter(path string, exp *Exporter) {
	v.usageEventType(path, "a mongodb exporter", exp)

	if exp.Database != "" && !storename.ValidMongoDatabase(exp.Database) {
		v.failf(path+".database", ErrInvalidValue, "expected a MongoDB database name")
	}

	if exp.KeyPrefix != "" &&
		(len(exp.KeyPrefix) > maxUsageCollectionPrefix || !mongoPrefixRE.MatchString(exp.KeyPrefix)) {
		v.failf(
			path+".keyPrefix",
			ErrInvalidValue,
			"expected 1 to %d characters of A-Z, a-z, 0-9 and _ (the collections are <keyPrefix>_buckets and <keyPrefix>_last)",
			maxUsageCollectionPrefix,
		)
	}

	v.usageBuckets(path, exp)
}

func (v *validator) redshift(path string, exp *Exporter) {
	v.require(path+".database", exp.Database != "", "")

	if (exp.ClusterIdentifier == "") == (exp.WorkgroupName == "") {
		v.failf(path, ErrInvalidValue, "exactly one of clusterIdentifier or workgroupName is required")
	}

	if exp.DBUser != "" && exp.WorkgroupName != "" {
		v.failf(path+".dbUser", ErrNotAllowed, "cannot be used with workgroupName")
	}

	if exp.DBUser != "" && exp.SecretARN != "" {
		v.failf(path+".dbUser", ErrNotAllowed, "dbUser and secretArn are mutually exclusive")
	}

	if exp.TableName != "" && !tableNameRE.MatchString(exp.TableName) {
		v.failf(path+".tableName", ErrInvalidValue, "not a valid table name")
	}
}

// headers checks the secrets of a header map, in the order of the names.
func (v *validator) headers(path string, headers map[string]Secret) {
	for _, name := range slices.Sorted(maps.Keys(headers)) {
		v.secret(path+".headers."+name, headers[name])
	}
}

// notifierKeys returns the keys a notifier kind allows besides keyKind and keyMeta, and the ones it requires.
func notifierKeys(kind string) ([]string, []string, bool) {
	switch kind {
	case NotifierSlack, NotifierMicrosoftTeams, NotifierDiscord:
		return []string{keyWebhookURL}, []string{keyWebhookURL}, true
	case NotifierWebhook:
		return []string{keyEndpointURL, keyMasked, "headers"}, []string{keyEndpointURL}, true
	}

	return nil, nil, false
}

func (v *validator) notifier(path string, notif *Notifier) {
	allowed, required, found := notifierKeys(notif.Kind)
	if !found {
		if notif.Kind == "" {
			v.fail(path+".kind", ErrMissingValue)
		} else {
			v.failf(path+".kind", ErrUnknownType, "%q", notif.Kind)
		}

		return
	}

	v.allowed(path, reflect.ValueOf(*notif), append([]string{keyKind, keyMeta}, allowed...), required)

	v.headers(path, notif.Headers)

	v.secret(path+".webhookUrl", notif.WebhookURL)
	v.secret(path+".endpointUrl", notif.EndpointURL)
	v.secret(path+".secret", notif.Secret)
}

// flagSetsSection checks the flag set sources and how they are polled. A file without the section is checked by [Load],
// which the relay and `config validate` use: it has nothing to serve.
func (v *validator) flagSetsSection() {
	v.defaultFlagSet()

	sets := v.cfg.FlagSets
	if sets == nil {
		return
	}

	v.flagSets()
	v.pollingBounds(sets)
	v.eventAccelerator(sets.Sources, sets.EventAccelerator)
}

// eventAccelerator checks the notification of a change: it needs an S3 source (S3 sends the events) and an sqs
// connection that sets the queue.
func (v *validator) eventAccelerator(sources []FlagSetSource, accel *EventAccelerator) {
	if accel == nil {
		return
	}

	hasS3 := false

	for _, src := range sources {
		conn, ok := v.cfg.Connections[src.Connection]
		hasS3 = hasS3 || ok && conn.S3 != nil
	}

	if !hasS3 {
		v.failf(pathAccelerator, ErrInvalidValue, "only an s3 source sends event notifications")
	}

	queue, ok := v.connectionRef(pathAccelerator+".connection", accel.Connection, TypeSQS)
	if ok && queue.SQS.QueueURL == "" {
		v.failf(pathAccelerator+".connection", ErrMissingValue, "connection %q sets no queueUrl", accel.Connection)
	}

	if accel.MinInterval != nil &&
		(time.Duration(*accel.MinInterval) < MinAcceleratorInterval ||
			time.Duration(*accel.MinInterval) > MaxAcceleratorInterval) {
		v.failf(pathAccelInterval, ErrInvalidValue, "expected from %s to %s", MinAcceleratorInterval,
			MaxAcceleratorInterval)
	}
}

// pollingBounds checks the interval and the jitter against what the relay accepts, so that every file that validates
// builds a relay. Tools that only read the destination skip it ([LoadOptions.SkipRelayChecks]).
func (v *validator) pollingBounds(sets *FlagSets) {
	if v.opts.SkipRelayChecks {
		return
	}

	if !(*sets.Jitter >= 0 && *sets.Jitter < MaxJitterFraction) {
		v.failf(
			"flagSets.jitter",
			ErrInvalidValue,
			"expected a number from 0 up to, not including, %v",
			MaxJitterFraction,
		)
	}

	if time.Duration(*sets.PollInterval) < MinPollInterval {
		v.failf("flagSets.pollInterval", ErrInvalidValue, "expected at least %s", MinPollInterval)
	}

	if *sets.MaxObjects < 1 {
		v.failf("flagSets.maxObjects", ErrInvalidValue, "expected a positive integer")
	}
}

// flagSets checks the sources.
func (v *validator) flagSets() {
	sources := v.cfg.FlagSets.Sources
	if len(sources) == 0 && v.cfg.Flags == nil {
		v.failf("flagSets.sources", ErrMissingValue, "name at least one source: a connection and a prefix")
	}

	seen := map[FlagSetSource]int{}

	for i, src := range sources {
		base := "flagSets.sources[" + strconv.Itoa(i) + "]"

		conn, ok := v.connectionRef(
			base+".connection",
			src.Connection,
			TypeS3,
			TypeFile,
			TypeGoogleStorage,
			TypeAzureBlobStorage,
			TypeKubernetesConfigMap,
			TypeRedis,
			TypeValkey,
			TypeHTTP,
			TypeGitHub,
			TypeGitLab,
			TypeBitbucket,
		)
		if ok && conn.S3 != nil && conn.S3.Bucket == "" {
			v.failf(base+".connection", ErrMissingValue, "connection %q sets no bucket", src.Connection)
		}

		if strings.HasPrefix(src.Prefix, "/") || strings.ContainsRune(src.Prefix, 0) ||
			strings.Contains(src.Prefix, "..") {
			v.failf(base+".prefix", ErrInvalidValue, "expected a key prefix without a leading slash and without ..")
		}

		v.sourceKey(base, src, conn, ok)

		if first, dup := seen[src]; dup {
			v.failf(base, ErrDuplicateKey, "same connection and prefix as flagSets.sources[%d]", first)
		}

		seen[src] = i
	}
}

// sourceKey checks the key of a flag set source: an http, github, gitlab, bitbucket, kubernetesConfigMap or mongodb
// connection must take one (none can be listed, so a prefix is refused), a redis connection may take one instead of a
// prefix, and no other connection takes one.
func (v *validator) sourceKey(base string, src FlagSetSource, conn Connection, known bool) {
	if !known {
		return
	}

	if conn.Redis != nil || conn.Valkey != nil {
		if src.Key != "" && src.Prefix != "" {
			v.failf(base, ErrInvalidValue, "set key or prefix, not both")
		}

		if src.Key != "" {
			v.setFileKey(base, src.Key)
		}

		v.redisPlace(base, src.Key, src.Prefix)

		return
	}

	if !conn.KeyOnly() {
		if src.Key != "" {
			v.failf(base+".key", ErrNotAllowed, errKeyKind, src.Connection)
		}

		return
	}

	if src.Prefix != "" {
		v.failf(base+".prefix", ErrNotAllowed, errHTTPPrefix, src.Connection)
	}

	if src.Key == "" {
		v.failf(base+".key", ErrMissingValue, "name the flag set file of connection %q", src.Connection)

		return
	}

	v.setFileKey(base, src.Key)
}

// redisPlace checks a key and a prefix of a redis source the way the store does, so that a source that could never
// be read is refused at the start: no control character, at most 1024 bytes.
func (v *validator) redisPlace(base, key, prefix string) {
	for _, place := range []struct{ field, text string }{{".key", key}, {".prefix", prefix}} {
		if len(place.text) > maxRedisKeyBytes || strings.ContainsFunc(place.text, unicode.IsControl) {
			v.failf(base+place.field, ErrInvalidValue,
				"expected a redis key of at most %d bytes and without a control character", maxRedisKeyBytes)
		}
	}
}

// setFileKey checks the key of a flag set file: a format the relay reads, and a clean relative path.
func (v *validator) setFileKey(base, key string) {
	lower := strings.ToLower(key)

	switch {
	case !strings.HasSuffix(lower, ".yaml") && !strings.HasSuffix(lower, ".yml") && !strings.HasSuffix(lower, ".json"):
		v.failf(base+".key", ErrInvalidValue, "expected a flag set file: .yaml, .yml or .json")
	case strings.HasPrefix(key, "/") || strings.ContainsRune(key, 0) || strings.Contains(key, ".."):
		v.failf(base+".key", ErrInvalidValue, "expected a key without a leading slash and without ..")
	}
}
