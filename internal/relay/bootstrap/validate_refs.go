package bootstrap

import (
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
)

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

type exporterSpec struct {
	connType string
	allowed  []string
}

// exporterKind returns the keys of an exporter kind and the connection type it needs.
func exporterKind(kind string) (exporterSpec, bool) {
	formats := []string{"filename", "csvTemplate", keyFormat, "parquetCompressionCodec", keyPath}

	switch kind {
	case ExporterFile:
		return exporterSpec{allowed: append([]string{"outputDir"}, formats[:4]...)}, true
	case ExporterWebhook:
		return exporterSpec{allowed: []string{keyEndpointURL, keySecret, "headers"}}, true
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
			allowed: []string{keyProjectID, "datasetId", "tableName", keyGoogleCredentials, "autoMigrate"},
		}, true
	case ExporterRedshift:
		return exporterSpec{connType: TypeRedshift, allowed: []string{keyConnection, "database", "clusterIdentifier",
			"workgroupName", "dbUser", "secretArn", "tableName", "autoMigrate"}}, true
	case ExporterAzure:
		return exporterSpec{allowed: append([]string{keyAccountName, "accountKey", keyContainer}, formats...)}, true
	case ExporterOTel:
		return exporterSpec{allowed: []string{"tracerName"}}, true
	}

	return exporterSpec{}, false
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

	v.headers(path, exp.Headers)

	for _, field := range []struct {
		name   string
		secret Secret
	}{
		{keyEndpointURL, exp.EndpointURL}, {keySecret, exp.Secret},
		{keyGoogleCredentials, exp.GoogleCredentials}, {"accountKey", exp.AccountKey},
	} {
		v.secret(path+"."+field.name, field.secret)
	}

	v.httpURL(path+".queueUrl", exp.QueueURL)

	if exp.MaxEventInMemory != nil && *exp.MaxEventInMemory < 1 {
		v.failf(path+".maxEventInMemory", ErrInvalidValue, "expected an integer of 1 or more")
	}

	v.pipeline(path, exp)

	if exp.Kafka != nil {
		for i, address := range exp.Kafka.Addresses {
			v.hostPort(path+".kafka.addresses["+strconv.Itoa(i)+"]", address)
		}

		v.kafka(path+".kafka", exp.Kafka)
	}

	var conn Connection

	if spec.connType != "" {
		conn, _ = v.connectionRef(path+".connection", exp.Connection, spec.connType)
	}

	v.exporterRequired(path, exp, conn)

	if exp.Format != "" {
		v.oneOf(path+".format", exp.Format, "json", "csv", "parquet")
	}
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
		v.require(path+".container", exp.Container != "", "")
		v.require(path+".accountName", exp.AccountName != "", "")
	}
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
		return []string{keyEndpointURL, keySecret, "headers"}, []string{keyEndpointURL}, true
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

// The paths of the settings of the event accelerator.
const (
	pathAccelerator   = "flagSets.eventAccelerator"
	pathAccelInterval = pathAccelerator + ".minInterval"
)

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

// maxRetryAttempts is the largest number of attempts of the retry of an exporter.
const maxRetryAttempts = 20

// pipeline checks the settings of the event pipeline of an exporter: the overflow policy, the limits of a batch,
// the drain and the retry.
func (v *validator) pipeline(path string, exp *Exporter) {
	v.oneOf(path+".overflowPolicy", exp.OverflowPolicy, OverflowDropNewest, OverflowDropOldest, OverflowBlock)

	if exp.BlockTimeout != nil && time.Duration(*exp.BlockTimeout) > MaxBlockTimeout {
		v.failf(path+".blockTimeout", ErrInvalidValue, "expected at most %s", MaxBlockTimeout)
	}

	if exp.DrainTimeout != nil && time.Duration(*exp.DrainTimeout) > MaxShutdownDuration {
		v.failf(path+".drainTimeout", ErrInvalidValue, "expected at most %s", MaxShutdownDuration)
	}

	if exp.MaxBytes != nil && int64(*exp.MaxBytes) > MaxBatchBytes {
		v.failf(path+".maxBytes", ErrInvalidValue, "expected at most %d bytes", MaxBatchBytes)
	}

	retry := exp.Retry
	if retry == nil {
		return
	}

	v.retryBounds(path+".retry", retry)
}

// retryBounds checks the retry of an exporter: what becomes of an exhausted batch, and the upper bound of its times.
func (v *validator) retryBounds(path string, retry *ExporterRetry) {
	v.oneOf(path+".onExhausted", retry.OnExhausted, RetryKeep, RetryDrop)

	if retry.MaxAttempts != nil && (*retry.MaxAttempts < 1 || *retry.MaxAttempts > maxRetryAttempts) {
		v.failf(path+".maxAttempts", ErrInvalidValue, "expected an integer from 1 to %d", maxRetryAttempts)
	}

	if retry.InitialBackoff != nil && retry.MaxBackoff != nil && *retry.InitialBackoff > *retry.MaxBackoff {
		v.failf(path+"."+keyInitialBackoff, ErrInvalidValue, "expected at most maxBackoff (%s)", retry.MaxBackoff)
	}

	for _, bound := range []struct {
		value *Duration
		key   string
		limit time.Duration
	}{
		{retry.InitialBackoff, keyInitialBackoff, MaxRetryBackoff}, {retry.MaxBackoff, keyMaxBackoff, MaxRetryBackoff},
		{retry.MaxElapsed, "maxElapsed", MaxRetryElapsed},
	} {
		if bound.value != nil && time.Duration(*bound.value) > bound.limit {
			v.failf(path+"."+bound.key, ErrInvalidValue, "expected at most %s", bound.limit)
		}
	}
}

// The keys of the retry of an exporter that the checks and the schema name.
const (
	keyInitialBackoff = "initialBackoff"
	keyMaxBackoff     = "maxBackoff"
)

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

// keyOnlyTypes names the connection types that cannot be listed: the text of the two refusals below.
const keyOnlyTypes = "http, github, gitlab, bitbucket, kubernetesConfigMap, mongodb, postgresql or dynamodb"

// errKeyKind is why a connection that lists takes no key.
const errKeyKind = "connection %q is not of type " + keyOnlyTypes + ": use prefix"

// errHTTPPrefix is why a connection that cannot be listed (see keyOnlyTypes) takes no prefix.
const errHTTPPrefix = "connection %q is of type " + keyOnlyTypes + ": it cannot be listed, so name the file with key"

// sourceKey checks the key of a flag set source: an http, github, gitlab, bitbucket, kubernetesConfigMap or mongodb
// connection must take one (none can be listed, so a prefix is refused), a redis connection may take one instead of a
// prefix, and no other connection takes one.
func (v *validator) sourceKey(base string, src FlagSetSource, conn Connection, known bool) {
	if !known {
		return
	}

	if conn.Redis != nil || conn.Valkey != nil {
		v.valkeyFlagSource(base+".connection", src.Connection, conn.Valkey)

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

// maxRedisKeyBytes is the longest key or prefix that the redis store reads (storekit.MaxCloudKeyBytes).
const maxRedisKeyBytes = 1024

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
