package bootstrap

import (
	jsonv2 "encoding/json/v2"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"time"

	"github.com/invopop/jsonschema"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// schemaID is the stable identifier of the schema: the published file, not the Go package path the generator would
// derive (that one changes when a package moves).
const schemaID jsonschema.ID = "https://github.com/BlackbirdWorks/semaphore/blob/main/.schema/bootstrap-schema.json"

// JSONSchema returns the JSON Schema of the bootstrap file, generated from the Go types, indented with 4 spaces
// like the other schema of the repository.
func JSONSchema() ([]byte, error) {
	r := &jsonschema.Reflector{
		FieldNameTag: "json",
	}

	root := r.Reflect(&Config{})
	root.ID = schemaID

	for _, t := range []reflect.Type{
		reflect.TypeFor[S3Connection](), reflect.TypeFor[KinesisConnection](),
		reflect.TypeFor[SQSConnection](), reflect.TypeFor[RedshiftConnection](), reflect.TypeFor[FileConnection](),
		reflect.TypeFor[HTTPConnection](), reflect.TypeFor[GitHubConnection](), reflect.TypeFor[GitLabConnection](),
		reflect.TypeFor[BitbucketConnection](),
		reflect.TypeFor[RedisConnection](),
		reflect.TypeFor[ValkeyConnection](),
		reflect.TypeFor[GoogleStorageConnection](), reflect.TypeFor[AzureBlobStorageConnection](),
		reflect.TypeFor[KubernetesConfigMapConnection](), reflect.TypeFor[MongoDBConnection](),
		reflect.TypeFor[PostgreSQLConnection](),
		reflect.TypeFor[DynamoDBConnection](), reflect.TypeFor[InProcessObject](),
	} {
		member := r.ReflectFromType(t)
		maps.Copy(root.Definitions, member.Definitions)
	}

	root.Title = "Semaphore relay proxy bootstrap file"

	restrictNamedMaps(root)
	setDurationDefaults(root)
	describeValkey(root)
	applyRules(root)
	allowEmptyEnums(root)
	addStartupSkip(root)
	describePipeline(root)
	requireByKind(root)
	requireNonBlank(root)
	storeRules(root)

	out, err := jsonv2.Marshal(root, jsonkit.Indented("    "))
	if err != nil {
		return nil, fmt.Errorf("marshal bootstrap schema: %w", err)
	}

	return append(out, '\n'), nil
}

// restrictNamedMaps limits the names of the connections, exporters and notifiers like the loader does.
func restrictNamedMaps(root *jsonschema.Schema) {
	config := root.Definitions["Config"]

	if name, ok := root.Definitions["Listener"].Properties.Get("name"); ok {
		name.Pattern = flagspec.NamePattern
	}

	for _, key := range []string{"connections", "exporters", "notifiers"} {
		prop, ok := config.Properties.Get(key)
		if !ok {
			continue
		}

		prop.PropertyNames = &jsonschema.Schema{
			Pattern: flagspec.NamePattern,
			Not:     &jsonschema.Schema{Const: "default"},
		}
	}
}

// requireByKind adds the keys that the loader requires, and forbids the keys it does not allow, for a kind, as
// if/then conditions on the discriminator. The key lists of notifiers and credentials come from the validator.
func requireByKind(root *jsonschema.Schema) {
	exporters := map[string][]string{
		ExporterFile:          {"outputDir"},
		ExporterWebhook:       {keyEndpointURL},
		ExporterS3:            {keyConnection},
		ExporterKinesis:       {keyConnection},
		ExporterGoogleStorage: {keyBucket},
		ExporterSQS:           {keyConnection},
		ExporterKafka: {
			keyKafka,
		},
		ExporterPubSub:     {keyProjectID, "topic"},
		ExporterBigQuery:   {keyProjectID, "datasetId"},
		ExporterRedshift:   {keyConnection, "database"},
		ExporterAzure:      {keyContainer, keyAccountName},
		ExporterLog:        nil,
		ExporterOTel:       nil,
		ExporterValkey:     {keyConnection},
		ExporterRedis:      {keyConnection},
		ExporterPostgreSQL: {keyConnection},
		ExporterMongoDB:    {keyConnection},
		ExporterDynamoDB:   {keyConnection},
	}

	exporterDef := root.Definitions["Exporter"]

	for _, kind := range slices.Sorted(maps.Keys(exporters)) {
		spec, _ := exporterKind(kind)
		addKindCondition(exporterDef, keyKind, kind, exporters[kind], spec.allowed, commonExporterKeys())
	}

	addRedshiftExclusions(exporterDef)

	notifierDef := root.Definitions["Notifier"]

	for _, kind := range []string{NotifierSlack, NotifierMicrosoftTeams, NotifierDiscord, NotifierWebhook} {
		allowed, required, _ := notifierKeys(kind)
		addKindCondition(notifierDef, keyKind, kind, required, allowed, []string{keyKind, keyMeta})
	}

	credentialsDef := root.Definitions["Credentials"]

	for _, kind := range []string{CredentialsStatic, CredentialsAssumeRole, CredentialsWebIdentity} {
		allowed, required, _ := credentialKeys(kind)
		addKindCondition(credentialsDef, keyType, kind, required, allowed, []string{keyType})
	}

	// an absent, empty or chain type means chain: none of the keys of the other types is allowed
	props := jsonschema.NewProperties()
	props.Set(
		keyType,
		&jsonschema.Schema{Enum: []any{CredentialsStatic, CredentialsAssumeRole, CredentialsWebIdentity}},
	)

	credentialsDef.AllOf = append(credentialsDef.AllOf, &jsonschema.Schema{
		If:   &jsonschema.Schema{Not: &jsonschema.Schema{Properties: props, Required: []string{keyType}}},
		Then: forbidden(credentialsDef, []string{keyType}),
	})
}

// addKindCondition adds: when the discriminator is the kind, the required keys are present and the keys that are
// neither allowed nor common are absent.
func addKindCondition(def *jsonschema.Schema, discriminator, kind string, required, allowed, common []string) {
	props := jsonschema.NewProperties()
	props.Set(discriminator, &jsonschema.Schema{Const: kind})

	then := forbidden(def, append(slices.Clone(allowed), common...))
	then.Required = required

	def.AllOf = append(def.AllOf, &jsonschema.Schema{
		If:   &jsonschema.Schema{Properties: props, Required: []string{discriminator}},
		Then: then,
	})
}

// forbidden is a schema that rejects every property of the definition that is not in the allowed list.
func forbidden(def *jsonschema.Schema, allowed []string) *jsonschema.Schema {
	props := jsonschema.NewProperties()

	for pair := def.Properties.Oldest(); pair != nil; pair = pair.Next() {
		if !slices.Contains(allowed, pair.Key) {
			props.Set(pair.Key, jsonschema.FalseSchema)
		}
	}

	return &jsonschema.Schema{Properties: props}
}

// setDurationDefaults sets the defaults of the Duration settings. A property that is a reference keeps no tag
// keyword, so they are set here.
func setDurationDefaults(root *jsonschema.Schema) {
	defaults := map[[2]string]time.Duration{
		{"FlagSets", "pollInterval"}: DefaultPollInterval, {"Config", "startTimeout"}: DefaultStartTimeout,
		{"Timeouts", "connect"}: DefaultConnectTimeout, {"Timeouts", "request"}: DefaultRequestTimeout,
		{"Retry", "maxBackoff"}: DefaultMaxBackoff, {"Exporter", "flushInterval"}: DefaultFlushInterval,
		{"Shutdown", "timeout"}: DefaultShutdownTimeout, {"Shutdown", "drainDelay"}: 0,
		{"EventAccelerator", "minInterval"}: DefaultAcceleratorInterval,
		{"Streams", "reconnectMin"}:         DefaultReconnectMinimum, {"Streams", "reconnectMax"}: DefaultReconnectMax,
	}

	if prop, ok := root.Definitions["FlagSets"].Properties.Get("pollInterval"); ok {
		prop.Description = "The loader also requires at least 1s; the schema cannot express that on a duration string."
	}

	for _, name := range []string{"versionHeader", "allowContextDateTime"} {
		if prop, ok := root.Definitions["Server"].Properties.Get(name); ok {
			prop.Default = true
		}
	}

	if prop, ok := root.Definitions[defStreams].Properties.Get("maxConnections"); ok {
		prop.Default, prop.Minimum = DefaultMaxStreams, "0"
	}

	for _, name := range []string{"maxConnectionsPerKey", "maxAnonymousConnections"} {
		if prop, ok := root.Definitions[defStreams].Properties.Get(name); ok {
			prop.Minimum = "0"
		}
	}

	for key, value := range defaults {
		if prop, ok := root.Definitions[key[0]].Properties.Get(key[1]); ok {
			if key[1] == "drainDelay" || key[0] == defStreams {
				prop.Default = Delay(value).String()
			} else {
				prop.Default = Duration(value).String()
			}
		}
	}
}

const (
	defStreams       = "Streams"
	keyMinVersion    = "minVersion"
	kafkaProducerDef = "KafkaProducer"
	defValkey        = "ValkeyConnection"
	defRedis         = "RedisConnection"
	defStoreSentinel = "StoreSentinel"
	// minClusterAddresses is the number of addresses from which a store connection is a cluster.
	minClusterAddresses = 2
)

// addStartupSkip lists startup on the connection types that refuse wait: they accept skip (the default) or
// nothing, as the loader does.
func addStartupSkip(root *jsonschema.Schema) {
	for _, name := range connectionDefs() {
		def := root.Definitions[name]
		if name == defValkey || name == defRedis || def == nil {
			continue
		}

		def.Properties.Set(keyStartup, &jsonschema.Schema{
			Type:        "string",
			Const:       string(StartupSkip),
			Description: "Only skip (the default, the same as no setting) is accepted: wait is for valkey and redis.",
		})
	}
}

// allowEmptyEnums lets the enumerated settings be written as an empty string: the loader treats an empty value as
// unset and applies the default. The discriminators (type, kind) stay strict, they have no default.
func allowEmptyEnums(root *jsonschema.Schema) {
	for _, key := range [][2]string{
		{"Listener", "role"}, {"TLS", keyMinVersion}, {"Logging", "level"}, {"Logging", keyFormat}, {"Tracing", "sampler"},
		{"Credentials", keyType}, {defS3Connection, "requestChecksumCalculation"}, {"HTTPTLS", keyMinVersion},
		{"MongoDBTLS", keyMinVersion},
		{defS3Connection, "responseChecksumValidation"}, {"Exporter", keyFormat},
		{"KafkaSASL", "mechanism"}, {"KafkaGSSAPI", "authType"},
		{defValkey, "pipelining"}, {defValkey, keyStartup}, {defRedis, keyStartup}, {"SegmentTuning", "normalize"},
		{kafkaProducerDef, "requiredAcks"}, {kafkaProducerDef, "compression"}, {kafkaProducerDef, "partitioner"},
	} {
		if prop, ok := root.Definitions[key[0]].Properties.Get(key[1]); ok {
			prop.Enum = append(prop.Enum, "")
		}
	}
}

// setNonEmpty is a schema that requires the properties to be present and not empty. The loader treats an empty
// string as unset, so "set" means present and not empty.
func setNonEmpty(names ...string) *jsonschema.Schema {
	props := jsonschema.NewProperties()

	for _, name := range names {
		props.Set(name, &jsonschema.Schema{MinLength: new(uint64(1))})
	}

	return &jsonschema.Schema{Properties: props, Required: names}
}

// addRedshiftExclusions adds the loader rules of the redshift exporter that tie keys together: exactly one of
// clusterIdentifier and workgroupName, dbUser not with workgroupName, dbUser not with secretArn.
func addRedshiftExclusions(def *jsonschema.Schema) {
	props := jsonschema.NewProperties()
	props.Set(keyKind, &jsonschema.Schema{Const: ExporterRedshift})

	def.AllOf = append(def.AllOf, &jsonschema.Schema{
		If: &jsonschema.Schema{Properties: props, Required: []string{keyKind}},
		Then: &jsonschema.Schema{
			AnyOf: []*jsonschema.Schema{setNonEmpty("clusterIdentifier"), setNonEmpty("workgroupName")},
			AllOf: []*jsonschema.Schema{
				{Not: setNonEmpty("clusterIdentifier", "workgroupName")},
				{Not: setNonEmpty("dbUser", "workgroupName")},
				{Not: setNonEmpty("dbUser", "secretArn")},
			},
		},
	})
}

// requireNonBlank makes the settings that the loader requires (and refuses blank) required in the schema: the
// region of an S3 or a DynamoDB connection and the path of a file connection.
func requireNonBlank(root *jsonschema.Schema) {
	for _, req := range [][2]string{{defS3Connection, "region"}, {"FileConnection", keyPath}, {"HTTPConnection", "url"},
		{"GitHubConnection", keySlug}, {"GitLabConnection", keySlug},
		{"BitbucketConnection", keySlug},
		{defGoogleStorage, keyBucket}, {defAzureBlobStorage, keyAccountName},
		{defAzureBlobStorage, keyContainer}, {defKubernetesConfigMap, "namespace"},
		{defKubernetesConfigMap, "configMap"}, {defMongoDB, "uri"}, {defMongoDB, keyDatabase},
		{defPostgreSQL, "uri"}, {"DynamoDBConnection", "region"}} {
		def := root.Definitions[req[0]]
		def.Required = append(def.Required, req[1])

		if prop, ok := def.Properties.Get(req[1]); ok {
			prop.Pattern = `\S`
		}
	}
}

// storeRules makes the schema agree with the loader on the redis and valkey connections as far as the schema can
// say it: the addresses are required, not empty and have no white space, and the settings that exclude each other
// are conditions on the discriminating keys. What the schema cannot say (the port range of an address) is in the
// loader only.
func storeRules(root *jsonschema.Schema) {
	hostPort := &jsonschema.Schema{Type: "string", Pattern: `^(\[[^\s@\]]+\]|[^\s@:\[\]]+):(0|[1-9][0-9]*)$`}

	for _, name := range []string{defRedis, defValkey} {
		def := root.Definitions[name]

		addresses, _ := def.Properties.Get("addresses")
		addresses.MinItems = new(uint64(1))
		addresses.Items = hostPort

		// the master is found through the addresses or through the sentinel setting: one of the two, never both
		def.AllOf = append(def.AllOf,
			&jsonschema.Schema{
				AnyOf: []*jsonschema.Schema{{Required: []string{"addresses"}}, {Required: []string{"sentinel"}}},
			},
			&jsonschema.Schema{Not: &jsonschema.Schema{Required: []string{"addresses", "sentinel"}}},
		)
	}

	sentinelAddresses, _ := root.Definitions[defStoreSentinel].Properties.Get("addresses")
	sentinelAddresses.MinItems = new(uint64(1))
	sentinelAddresses.Items = hostPort

	masterName, _ := root.Definitions[defStoreSentinel].Properties.Get("masterName")
	masterName.Pattern = `^\S+$`

	two := uint64(minClusterAddresses)
	cluster := withProp("cluster", &jsonschema.Schema{Const: true}, "cluster")
	multiple := withProp("addresses", &jsonschema.Schema{MinItems: &two}, "addresses")
	zeroDB := withProp("db", &jsonschema.Schema{Const: 0})

	redis := root.Definitions[defRedis]
	redis.AllOf = append(redis.AllOf,
		&jsonschema.Schema{If: withProp("sentinel", &jsonschema.Schema{}, "sentinel"), Then: withProp("cluster",
			&jsonschema.Schema{Const: false})},
		&jsonschema.Schema{If: cluster, Then: zeroDB},
		&jsonschema.Schema{If: multiple, Then: zeroDB},
	)

	valkey := root.Definitions[defValkey]
	valkey.AllOf = append(valkey.AllOf, &jsonschema.Schema{
		If: multiple, Then: withProp("forceSingleClient", &jsonschema.Schema{Const: false}),
	})

	emptyNames := withProp("caBundleFile", &jsonschema.Schema{Const: ""})
	emptyNames.Properties.Set("serverName", &jsonschema.Schema{Const: ""})

	tls := root.Definitions["StoreTLS"]
	tls.AllOf = append(tls.AllOf, &jsonschema.Schema{
		If:   &jsonschema.Schema{Not: withProp("enable", &jsonschema.Schema{Const: true}, "enable")},
		Then: emptyNames,
	})
}

// withProp is a schema with one property, and the required keys.
func withProp(name string, prop *jsonschema.Schema, required ...string) *jsonschema.Schema {
	props := jsonschema.NewProperties()
	props.Set(name, prop)

	return &jsonschema.Schema{Properties: props, Required: required}
}

// clientText is the description of the client section of a redis or a valkey connection.
const clientText = "Any other option of the client library of the connection (valkey-go ClientOption for valkey, " +
	"go-redis UniversalOptions for redis), by the name the library gives it, written as in Go (MaxFlushDelay) or in " +
	"lowerCamel " +
	"form (maxFlushDelay). Durations are strings such as 5s. The decoding is strict: an unknown key, a wrong type and " +
	"a field that YAML cannot carry are errors, and the keys of the connection that have a setting of its own, with " +
	"every credential, are refused. The keys are not listed here: they are the fields of the options struct of the " +
	"pinned library version. A different behaviour is a second connection."

// httpClientText is the description of the client section of an http, github, gitlab or bitbucket connection.
const httpClientText = "The plain options of the HTTP transport of the connection, by the name Go gives them, " +
	"written as " +
	"in Go (MaxIdleConns) or in lowerCamel form (maxIdleConns): maxIdleConns, maxIdleConnsPerHost, maxConnsPerHost, " +
	"idleConnTimeout, expectContinueTimeout, disableKeepAlives, forceAttemptHTTP2, readBufferSize, writeBufferSize. " +
	"Durations are strings such as 5s. The decoding is strict: an unknown key, a wrong type and a number out of its " +
	"range are errors, and the settings that have a key of their own (timeouts), the proxy, the dialer, TLS and the " +
	"size limits are refused. A different behaviour is a second connection."

// awsClientText is the description of the client section of an AWS connection.
const awsClientText = "More options of the AWS client of the connection: retryMode (standard or adaptive), " +
	"useDualStackEndpoint, useFIPSEndpoint, disableRequestCompression, requestMinCompressSizeBytes, and for an s3 " +
	"connection useAccelerate, useARNRegion and disableMultiRegionAccessPoints. The key http holds the options of the " +
	"HTTP transport of the client (maxIdleConns, maxIdleConnsPerHost, maxConnsPerHost, idleConnTimeout, " +
	"tlsHandshakeTimeout, expectContinueTimeout, disableKeepAlives, forceAttemptHTTP2, readBufferSize, " +
	"writeBufferSize). Written as in Go or in lowerCamel form; durations are strings such as 5s. The decoding is " +
	"strict: an unknown key, a wrong type and a number out of its range are errors. The endpoint, the credentials, " +
	"the region, the timeouts, the retry settings and the TLS bundle have keys of their own and are refused here."

// cloudClientText is the description of the client section of a googleStorage or azureBlobStorage connection.
const cloudClientText = "The plain options of the HTTP transport of the connection, by the name Go gives them, " +
	"written as in Go (MaxIdleConns) or in lowerCamel form (maxIdleConns): maxIdleConns, maxIdleConnsPerHost, " +
	"maxConnsPerHost, idleConnTimeout, tlsHandshakeTimeout, responseHeaderTimeout, expectContinueTimeout, " +
	"disableKeepAlives, forceAttemptHTTP2, readBufferSize, writeBufferSize. Durations are strings such as 5s. The " +
	"decoding is strict: an unknown key, a wrong type and a number out of its range are errors, and the proxy, the " +
	"dialer, TLS and the size limits are refused. The retries stay with the relay and are not settable."

// postgresClientText is the description of the client section of a postgresql connection.
const postgresClientText = "More options of the connection pool and of the session of the connection: maxConns, " +
	"minConns, minIdleConns, maxConnLifetime, maxConnLifetimeJitter, maxConnIdleTime, healthCheckPeriod, " +
	"connectTimeout, and runtimeParams with application_name, statement_timeout, lock_timeout and " +
	"idle_in_transaction_session_timeout. Written as in Go or in lowerCamel form; durations are strings such as 5s. " +
	"The decoding is strict: an unknown key, a wrong type and a number out of its range are errors. The host, the " +
	"port, the database, the user, the password, TLS and every other session parameter are not settable here: they " +
	"belong to the uri and the tls section."

// defaultReread is how many times a flag read is tried again when the retry block does not say.
const defaultReread = 3

// describeStoreRetry describes the attempts and the backoff of the retry block of a valkey or redis connection.
func describeStoreRetry(root *jsonschema.Schema) {
	if def, ok := root.Definitions["StoreRetry"]; ok {
		if prop, found := def.Properties.Get("attempts"); found {
			prop.Description = "How many times a read of the flag keys is tried again after the first try, when a value grew " +
				"while it was read. Absent block: 3. 0 also turns the network retry of a valkey connection off."
			prop.Default = defaultReread
		}

		if prop, found := def.Properties.Get("backoff"); found {
			prop.Description = "The pause between two tries of that read. Absent: none. At most 10s."
		}
	}
}

// describeValkey sets the values and the default of the pipelining of a valkey connection, and the description of the
// client section of a valkey and of a redis connection.
func describeValkey(root *jsonschema.Schema) {
	for _, def := range []string{defValkey, defRedis} {
		if prop, ok := root.Definitions[def].Properties.Get("client"); ok {
			prop.Description = clientText
		}
	}

	describeStoreRetry(root)

	awsKinds := []string{defS3Connection, "KinesisConnection", "SQSConnection", "RedshiftConnection", defDynamoDB}

	for _, def := range awsKinds {
		if prop, ok := root.Definitions[def].Properties.Get("client"); ok {
			prop.Description = awsClientText
		}
	}

	for _, def := range []string{"GoogleStorageConnection", "AzureBlobStorageConnection"} {
		if prop, ok := root.Definitions[def].Properties.Get("client"); ok {
			prop.Description = cloudClientText
		}
	}

	if prop, ok := root.Definitions["PostgreSQLConnection"].Properties.Get("client"); ok {
		prop.Description = postgresClientText
	}

	for _, def := range []string{defHTTP, defGitHub, defGitLab, defBitbucket} {
		if prop, ok := root.Definitions[def].Properties.Get("client"); ok {
			prop.Description = httpClientText
		}
	}

	if prop, ok := root.Definitions[defValkey].Properties.Get("pipelining"); ok {
		prop.Enum = []any{PipeliningAlways, PipeliningAuto}
		prop.Default = PipeliningAuto
	}
}

// describePipeline sets the enumeration, the defaults and the descriptions of the pipeline settings of an exporter
// and of its retry. Their struct tags stay short; the schema carries the words.
func describePipeline(root *jsonschema.Schema) {
	describe := func(def, key, text string, enum []any, def0 any) {
		prop, ok := root.Definitions[def].Properties.Get(key)
		if !ok {
			return
		}

		prop.Description = text
		prop.Enum = enum

		if def0 != nil {
			prop.Default = def0
		}
	}

	describe("Exporter", "overflowPolicy",
		"What a full queue of the exporter does: dropNewest drops the new event, dropOldest drops the oldest queued "+
			"one, block waits up to blockTimeout for room (in the queue and in the event store) and then drops the new event. "+
			"An empty value is the default.",
		[]any{OverflowDropNewest, OverflowDropOldest, OverflowBlock, ""}, OverflowDropNewest)
	describe(
		"Exporter",
		"blockTimeout",
		"With overflowPolicy block: an event is never dropped for lack of room before blockTimeout has passed since IT "+
			"was offered to the exporter; the wait covers the queue of the exporter and its event store together. On "+
			"shutdown or reload the rest is offered once and counted. At most 10s.",
		nil,
		Duration(DefaultBlockTimeout).String(),
	)
	describe("Exporter", "drainTimeout",
		"The longest the exporter flushes what it holds when it is removed, changed or the relay shuts down; what is "+
			"left is dropped and counted.", nil, Duration(DefaultExporterDrainTimeout).String())
	describe("Exporter", "maxBytes",
		"Largest batch handed to the exporter, in bytes of its events as JSON. A batch is cut when this or "+
			"maxEventInMemory is reached; an event larger than this goes alone. Unset or zero: no byte limit.", nil, nil)

	for _, retry := range []struct {
		defaultValue any
		key          string
	}{
		{DefaultRetryAttempts, "maxAttempts"},
		{Duration(DefaultRetryInitialBackoff).String(), keyInitialBackoff},
		{Duration(DefaultRetryMaxBackoff).String(), keyMaxBackoff},
		{Duration(DefaultRetryMaxElapsed).String(), "maxElapsed"},
	} {
		describe("ExporterRetry", retry.key, "Retry of a failed export, with exponential backoff and jitter.", nil,
			retry.defaultValue)
	}

	describe("ExporterRetry", "onExhausted",
		"What becomes of a batch that fails every attempt: keep hands it back to be sent again at the next flush "+
			"(nothing is lost until the store of the exporter overflows), drop drops it and counts it. An empty "+
			"value is the default.",
		[]any{RetryKeep, RetryDrop, ""}, RetryKeep)

	if prop, ok := root.Definitions["ExporterRetry"].Properties.Get("maxAttempts"); ok {
		prop.Minimum = "1"
		prop.Maximum = "20"
		prop.Description = "Attempts of one batch, the first included: 1 means no retry."
	}
}
