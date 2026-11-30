package bootstrap

import (
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/controlplane/manifestsig"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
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
	for _, name := range sortedKeys(headers) {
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

func (v *validator) controlPlane() {
	if v.waysOfRunning() {
		return
	}

	plane := v.cfg.ControlPlane

	conn, ok := v.connectionRef("controlPlane.connection", plane.Connection, TypeS3, TypeFile, TypeHTTP,
		TypeGoogleStorage, TypeAzureBlobStorage)
	if ok && conn.S3 != nil && conn.S3.Bucket == "" {
		v.failf("controlPlane.connection", ErrMissingValue, "connection %q sets no bucket", plane.Connection)
	}

	manifest := plane.Manifest
	v.require("controlPlane.manifest.key", strings.TrimSpace(manifest.Key) != "", "")

	if strings.TrimSpace(manifest.Channel) == "" {
		v.failf("controlPlane.manifest.channel", ErrInvalidValue, "expected a channel name")
	}

	v.pollingBounds(manifest)

	v.manifestKey(conn, ok, manifest.Key)

	if *manifest.MaxObjects < 1 {
		v.failf("controlPlane.manifest.maxObjects", ErrInvalidValue, "expected a positive integer")
	}

	v.signatures(conn, ok, &manifest)
	v.eventAccelerator(conn, ok, manifest.Accelerator)
}

// waysOfRunning checks which way the file runs the relay, and reports whether the published way's checks are not
// needed: the direct way (flagSets.sources) or no control plane at all.
func (v *validator) waysOfRunning() bool {
	plane := v.cfg.ControlPlane
	direct := v.cfg.FlagSets != nil
	published := plane != nil && (plane.Connection != "" || plane.Manifest.Key != "")

	switch {
	case direct && published:
		v.failf("flagSets", ErrNotAllowed, "flagSets.sources (direct flag set files) and controlPlane.connection "+
			"with controlPlane.manifest.key (a published manifest) are two ways of running: set one of them")

		return true
	case direct:
		v.flagSets()
		v.directBounds(plane.Direct)

		return true
	case plane != nil && !published:
		v.failf("controlPlane", ErrMissingValue, "set flagSets.sources (the relay reads flag set files itself) "+
			"or controlPlane.connection with controlPlane.manifest.key (a published manifest)")

		return true
	case plane == nil:
		return true
	}

	return false
}

// The paths of the settings of the event accelerator.
const (
	pathAccelerator   = "controlPlane.manifest.eventAccelerator"
	pathAccelInterval = pathAccelerator + ".minInterval"
)

// eventAccelerator checks the notification of the manifest: it needs an S3 control plane (S3 sends the events) and an
// sqs connection that sets the queue.
func (v *validator) eventAccelerator(plane Connection, found bool, accel *EventAccelerator) {
	if accel == nil {
		return
	}

	if found && plane.S3 == nil {
		v.failf(pathAccelerator, ErrInvalidValue, "only an s3 control plane sends event notifications")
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

// signatures checks the trusted keys of the manifest signature: ids, uniqueness, and the key text when it is inline.
func (v *validator) signatures(conn Connection, found bool, manifest *Manifest) {
	sigs := manifest.Signatures
	if sigs == nil {
		return
	}

	if sigs.Required && len(sigs.Keys) == 0 {
		v.failf("controlPlane.manifest.signatures.keys", ErrMissingValue, "required verification needs a trusted key")
	}

	if sigs.Required && found && conn.HTTP != nil && !manifestreader.ValidHTTPKey(manifestsig.KeyFor(manifest.Key)) {
		v.failf("controlPlane.manifest.key", ErrInvalidValue, "the signature key (key plus %q) is too long for the URL",
			manifestsig.KeySuffix)
	}

	seen := map[string]bool{}

	for i := range sigs.Keys {
		v.trustedKey(fmt.Sprintf("controlPlane.manifest.signatures.keys[%d]", i), &sigs.Keys[i], seen)
	}
}

// trustedKey checks one trusted key: its id (valid, unique among seen) and exactly one source for the key, which is
// parsed when it is inline.
func (v *validator) trustedKey(path string, key *TrustedKey, seen map[string]bool) {
	switch {
	case manifestsig.CheckKeyID(key.ID) != nil:
		v.failf(
			path+".id",
			ErrInvalidValue,
			"expected 1 to %d characters of A-Z a-z 0-9 . _ -",
			manifestsig.MaxKeyIDBytes,
		)
	case seen[key.ID]:
		v.failf(path+".id", ErrInvalidValue, "duplicate key id")
	}

	seen[key.ID] = true

	switch {
	case (key.PublicKey == "") == (key.PublicKeyFile == ""):
		v.failf(path, ErrInvalidValue, "set exactly one of publicKey and publicKeyFile")
	case key.PublicKey != "":
		_, err := manifestsig.ParsePublicKey([]byte(key.PublicKey))
		if err != nil {
			v.failf(path+".publicKey", ErrInvalidValue, "expected a PEM ed25519 public key (PKIX)")
		}
	}
}

// manifestKey checks the manifest key against the rules of the store of the control plane connection: a clean
// relative path below the directory of a file connection, an absolute bucket key (no leading slash) for S3.
func (v *validator) manifestKey(conn Connection, found bool, key string) {
	if !found || strings.TrimSpace(key) == "" {
		return
	}

	switch {
	case conn.File != nil && !manifestreader.ValidFileKey(key):
		v.failf("controlPlane.manifest.key", ErrInvalidValue, "expected a clean relative path below the directory")
	case conn.HTTP != nil && !manifestreader.ValidHTTPKey(key):
		v.failf(
			"controlPlane.manifest.key",
			ErrInvalidValue,
			"expected a clean relative path of at most %d bytes below the URL",
			manifestreader.MaxHTTPKeyBytes,
		)
	case conn.Cloud != nil && !manifestreader.ValidCloudName(cloudPrefix(conn.Cloud), key):
		v.failf(
			"controlPlane.manifest.key",
			ErrInvalidValue,
			"expected a clean relative path without control characters, and the object name (prefix included) at most %d bytes",
			manifestreader.MaxCloudKeyBytes,
		)
	case conn.S3 != nil && !manifestreader.ValidKey(key):
		v.failf("controlPlane.manifest.key", ErrInvalidValue, "expected a bucket key without a leading slash")
	}
}

// pollingBounds checks the interval and the jitter against what the manifest reader accepts, so that every file that
// validates builds a relay. Tools that only read the destination skip it ([LoadOptions.SkipRelayChecks]).
func (v *validator) pollingBounds(manifest Manifest) {
	if v.opts.SkipRelayChecks {
		return
	}

	if !(*manifest.Jitter >= 0 && *manifest.Jitter < manifestreader.MaxJitterFraction) {
		v.failf("controlPlane.manifest.jitter", ErrInvalidValue, "expected a number from 0 up to, not including, %v",
			manifestreader.MaxJitterFraction)
	}

	if time.Duration(*manifest.PollInterval) < manifestreader.MinPollInterval {
		v.failf("controlPlane.manifest.pollInterval", ErrInvalidValue, "expected at least %s",
			manifestreader.MinPollInterval)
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

// flagSets checks the sources of the direct way.
func (v *validator) flagSets() {
	sources := v.cfg.FlagSets.Sources
	if len(sources) == 0 {
		v.failf("flagSets.sources", ErrMissingValue, "name at least one source: a connection and a prefix")
	}

	seen := map[FlagSetSource]int{}

	for i, src := range sources {
		base := "flagSets.sources[" + strconv.Itoa(i) + "]"

		conn, ok := v.connectionRef(base+".connection", src.Connection, TypeS3, TypeFile)
		if ok && conn.S3 != nil && conn.S3.Bucket == "" {
			v.failf(base+".connection", ErrMissingValue, "connection %q sets no bucket", src.Connection)
		}

		if strings.HasPrefix(src.Prefix, "/") || strings.ContainsRune(src.Prefix, 0) ||
			strings.Contains(src.Prefix, "..") {
			v.failf(base+".prefix", ErrInvalidValue, "expected a key prefix without a leading slash and without ..")
		}

		if first, dup := seen[src]; dup {
			v.failf(base, ErrDuplicateKey, "same connection and prefix as flagSets.sources[%d]", first)
		}

		seen[src] = i
	}
}

// directBounds checks the polling of the direct way, as pollingBounds does for the manifest.
func (v *validator) directBounds(direct Direct) {
	if v.opts.SkipRelayChecks {
		return
	}

	if !(*direct.Jitter >= 0 && *direct.Jitter < manifestreader.MaxJitterFraction) {
		v.failf("controlPlane.direct.jitter", ErrInvalidValue, "expected a number from 0 up to, not including, %v",
			manifestreader.MaxJitterFraction)
	}

	if time.Duration(*direct.PollInterval) < manifestreader.MinPollInterval {
		v.failf(
			"controlPlane.direct.pollInterval",
			ErrInvalidValue,
			"expected at least %s",
			manifestreader.MinPollInterval,
		)
	}

	if *direct.MaxObjects < 1 {
		v.failf("controlPlane.direct.maxObjects", ErrInvalidValue, "expected a positive integer")
	}

	if *direct.ClaimGrace < 0 {
		v.failf("controlPlane.direct.claimGrace", ErrInvalidValue, "expected 0 or a positive duration")
	}

}
