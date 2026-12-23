package bootstrap

import (
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
	"github.com/blackbirdworks/semaphore/pkgs/storename"
	"github.com/blackbirdworks/semaphore/pkgs/validate"
)

// The tags that the struct-level rules report. The text and the sentinel of each are in [customRules].
const (
	tagSentinelAddresses = "sentinel_addresses"
	tagSentinelCluster   = "sentinel_cluster"
	tagSentinelSingle    = "sentinel_single_client"
	tagClusterDB         = "cluster_db"
	tagSingleClient      = "single_client"
	tagTLSDisabled       = "tls_disabled"
	tagDuplicateAddress  = "duplicate_address"
	tagDuplicateKey      = "duplicate_key"
	tagIOBelowLookup     = "io_below_lookup"
	tagInlineLiteral     = "inline_secret"
	tagEmptyLiteral      = "empty_secret"
	tagEnvName           = "env_name"
	tagMaxLabelsMin      = "max_segment_labels_min"
	tagMaxLabelsNeed     = "max_segment_labels_needs_series"
	tagEndpointProblem   = "endpoint_problem"
	tagContextNoConfig   = "context_without_kubeconfig"
	tagServiceAuth       = "service_account_auth"
	tagServiceCA         = "service_account_ca"
	tagKubeconfigServer  = "kubeconfig_names_server"
	tagKubeconfigAuth    = "kubeconfig_auth"
	tagKubeconfigCA      = "kubeconfig_ca"
	tagKubeconfigTLS13   = "kubeconfig_tls_floor"
	tagNotBlank          = "notblank"
	tagKafkaTLSPair      = "kafka_tls_pair"
	tagBackoffOrder      = "backoff_order"
	tagCloudKeyJSON      = "cloudkeyjson"
	tagCloudPrefix       = "cloudprefix"
	tagSpanAttribute     = "span_attribute_problem"
	tagDynamoTable       = "dynamo_table"
	tagAzureAccount      = "azure_account"
	tagAzureContainer    = "azure_container"
)

const (
	keyCABundleFile = "caBundleFile"
	keyServerName   = "serverName"
)

const keyEndpoint = "endpoint"

var kafkaVersionRE = regexp.MustCompile(`^\d+\.\d+\.\d+(\.\d+)?$`)

// customRule is the sentinel and the text of a tag of this package.
type customRule struct {
	sentinel error
	tag      string
	message  string
}

// secretProblem is the rule a secret breaks and the key below the secret to report it at. An empty tag is no problem.
type secretProblem struct {
	key string
	tag string
}

// customRules are the rules that tags of the library cannot say. A tag that is in neither this list nor the
// sentinel switch of [sentinelOf] is an invalid value.
func customRules() []customRule {
	return []customRule{
		{
			ErrNotAllowed,
			tagSentinelAddresses,
			"not with sentinel: the sentinels are sentinel.addresses and the master is " +
				"found through them",
		},
		{ErrNotAllowed, tagSentinelCluster, "not with sentinel: sentinel mode is not a cluster"},
		{ErrNotAllowed, tagSentinelSingle, "not with sentinel: the sentinels find the master"},
		{ErrNotAllowed, tagClusterDB, "a cluster has no database number"},
		{ErrNotAllowed, tagSingleClient, "one address only"},
		{ErrNotAllowed, tagTLSDisabled, "tls.enable is false"},
		{ErrDuplicateName, tagDuplicateAddress, "same address as addresses[{param}]"},
		{ErrDuplicateKey, tagDuplicateKey, "same key as flagFiles[{param}]"},
		{
			ErrInvalidValue,
			tagIOBelowLookup,
			"expected at least lookupTimeout ({param}): a connection deadline below it " +
				"cuts healthy replies",
		},
		{ErrInlineSecret, tagInlineLiteral, ""},
		{ErrMissingValue, tagEmptyLiteral, "empty secret"},
		{ErrInvalidSecret, tagEnvName, "not a valid environment variable name"},
		{ErrInvalidValue, tagMaxLabelsMin, "expected at least 1"},
		{ErrInvalidValue, tagMaxLabelsNeed, "needs observability.metrics.perSegmentLabels: true"},
		{ErrInvalidValue, tagEndpointProblem, "{param}"},
		{ErrInvalidValue, tagSpanAttribute, "{param}"},
		{ErrNotAllowed, tagContextNoConfig, "a context belongs to a kubeconfig file: set kubeconfig"},
		{ErrNotAllowed, tagServiceAuth, "a service account brings its own token: set endpoint to use a token file"},
		{ErrNotAllowed, tagServiceCA, "a service account brings its own CA: set endpoint to use a CA bundle"},
		{ErrNotAllowed, tagKubeconfigServer, "the kubeconfig file names the API server: set endpoint or kubeconfig"},
		{ErrNotAllowed, tagKubeconfigAuth, "the kubeconfig file brings its own credentials"},
		{ErrNotAllowed, tagKubeconfigCA, "the kubeconfig file brings its own CA"},
		{ErrNotAllowed, tagKubeconfigTLS13, "a kubeconfig client keeps the TLS 1.2 floor of client-go"},
		{ErrInvalidValue, tagKafkaTLSPair, "certFile and keyFile go together"},
		{ErrInvalidValue, tagBackoffOrder, "expected at most maxBackoff ({param})"},
		{
			ErrInvalidValue, tagDynamoTable,
			"expected a DynamoDB table name: 3 to 255 letters, digits, underscore, hyphen or dot",
		},
		{
			ErrInvalidValue, tagAzureAccount,
			"expected an Azure Storage account name of ASCII letters, digits or hyphens, not starting or ending with -",
		},
		{
			ErrInvalidValue, tagAzureContainer,
			"expected an Azure container name of ASCII letters, digits or hyphens, not starting or ending with -",
		},
		{ErrInvalidValue, tagCloudKeyJSON, "expected a clean relative key that ends in .json"},
		{ErrInvalidValue, tagCloudPrefix, "expected a prefix without control characters, at most " +
			strconv.Itoa(storekit.MaxCloudKeyBytes) + " bytes"},
	}
}

// sentinelOf returns the sentinel error of a rule that failed: a missing value for required and filled, the sentinel
// of a custom rule, and an invalid value for every other tag (min, max, oneof, hostport).
func sentinelOf(tag string) error {
	if tag == "required" || tag == "filled" || tag == tagNotBlank || tag == "required_if" {
		return ErrMissingValue
	}

	for _, rule := range customRules() {
		if rule.tag == tag {
			return rule.sentinel
		}
	}

	return ErrInvalidValue
}

// newRules builds the validator of the bootstrap file: the generic rules of pkgs/validate, the rules of this package
// and the struct-level rules.
func newRules() *validate.Validator {
	rules := validate.New()

	rules.Type(func(field reflect.Value) any { return time.Duration(field.Int()) }, Duration(0))

	rules.Tag(tagCloudKeyJSON, "", cloudKeyJSON)
	rules.Tag(tagCloudPrefix, "", cloudPrefix)
	rules.Alias("overflow", "oneof="+OverflowDropNewest+" "+OverflowDropOldest+" "+OverflowBlock)
	rules.Tag(tagNotBlank, "", notBlank)
	rules.Tag("kafkaversion", "expected a version such as 3.6.0", func(field reflect.Value, _ string) bool {
		return kafkaVersionRE.MatchString(field.String())
	})
	rules.Message("required_if=Mechanism GSSAPI", "the GSSAPI mechanism needs its settings")
	rules.Tag("kubenamespace", "expected a Kubernetes namespace name", onName(storename.ValidKubeNamespace))
	rules.Tag("kubename", "expected a Kubernetes ConfigMap name", onName(storename.ValidKubeName))
	rules.Tag("cloudpath", "expected a clean relative path", onName(storekit.ValidCloudPrefix))

	for _, rule := range customRules() {
		rules.Message(rule.tag, rule.message)
	}

	validate.Struct(rules, secretRule)
	validate.Struct(rules, tlsRule)
	validate.Struct(rules, sentinelRule)
	validate.Struct(rules, redisRule)
	validate.Struct(rules, valkeyRule)
	validate.Struct(rules, metricsRule)
	validate.Struct(rules, spanAttributesRule)
	validate.Struct(rules, googleRule)
	validate.Struct(rules, azureRule)
	validate.Struct(rules, configMapRule)
	validate.Struct(rules, dynamoRule)
	validate.Struct(rules, kafkaNetRule)
	validate.Struct(rules, retryRule)

	return rules
}

func notBlank(field reflect.Value, _ string) bool { return strings.TrimSpace(field.String()) != "" }

// onName makes a rule of a check on a string.
func onName(check func(string) bool) func(reflect.Value, string) bool {
	return func(field reflect.Value, _ string) bool { return check(field.String()) }
}

func cloudKeyJSON(field reflect.Value, _ string) bool {
	key := field.String()

	return storekit.ValidCloudKey(key) && strings.HasSuffix(strings.ToLower(key), ".json")
}

func cloudPrefix(field reflect.Value, _ string) bool {
	prefix := field.String()

	return len(prefix) <= storekit.MaxCloudKeyBytes && !strings.ContainsFunc(prefix, unicode.IsControl)
}

// tagged checks a struct with its tags and records every violation like a hand-written check does.
func (v *validator) tagged(path string, value any) {
	violations, err := v.rules.Validate(path, value)
	// an error of the rules themselves (a code defect) is kept as it is: errors.Join leaves a nil out
	v.errs = append(v.errs, err)

	for _, item := range v.reported(violations) {
		v.failf(item.Path, sentinelOf(item.Tag), "%s", item.Detail)
	}
}

// reported puts the violations in the order an operator reads them and leaves out what the options or another
// violation make noise: the plain-value rules of secrets follow the option, and a section that is refused as a whole
// (a sentinel next to addresses) reports the conflict first and none of its own problems.
func (v *validator) reported(violations []validate.Violation) []validate.Violation {
	var first, rest []validate.Violation

	refused := ""

	for _, item := range violations {
		if item.Tag == tagSentinelAddresses {
			refused = strings.TrimSuffix(item.Path, "addresses") + "sentinel."
		}
	}

	for _, item := range violations {
		switch {
		case item.Tag == tagInlineLiteral && v.opts.AllowInlineSecrets:
		case item.Tag == tagEmptyLiteral && !v.opts.AllowInlineSecrets:
		case refused != "" && strings.HasPrefix(item.Path, refused):
		case item.Tag == tagSentinelAddresses:
			first = append(first, item)
		default:
			rest = append(rest, item)
		}
	}

	return append(first, rest...)
}

// secretFault says which rule a secret breaks: the key to report at (empty for the secret itself) and the tag, or an
// empty tag for a secret that is fine.
func secretFault(secret *Secret, allowInline bool) secretProblem {
	switch {
	case secret.kind == secretInline && !allowInline:
		return secretProblem{tag: tagInlineLiteral}
	case secret.kind == secretInline && secret.value == "":
		return secretProblem{tag: tagEmptyLiteral}
	case (secret.kind == secretFromEnv || secret.kind == secretFromEnvB64) && !envNameRE.MatchString(secret.value):
		return secretProblem{key: secret.key(), tag: tagEnvName}
	}

	return secretProblem{}
}

// secretRule checks a secret. A plain value is always reported (the rules hold no state of a run):
// [validator.tagged] drops that report when the options allow inline secrets, and drops the empty report when they do
// not.
func secretRule(secret *Secret, report validate.Report) {
	problem := secretFault(secret, false)
	if problem.tag != "" {
		report(problem.key, problem.tag, "")
	}

	if secret.kind == secretInline && secret.value == "" {
		report("", tagEmptyLiteral, "")
	}
}

// tlsRule: the details of TLS are for a connection that has TLS on.
func tlsRule(tlsCfg *StoreTLS, report validate.Report) {
	if tlsCfg.Enable {
		return
	}

	if tlsCfg.CABundleFile != "" {
		report(keyCABundleFile, tagTLSDisabled, "")
	}

	if tlsCfg.ServerName != "" {
		report(keyServerName, tagTLSDisabled, "")
	}
}

// sentinelRule: no address twice.
func sentinelRule(sentinel *StoreSentinel, report validate.Report) {
	reportDuplicateAddresses("addresses", sentinel.Addresses, report)
}

// reportDuplicateAddresses reports each address that an earlier one of the list repeats, at its index.
func reportDuplicateAddresses(field string, addresses []string, report validate.Report) {
	seen := map[string]int{}

	for i, address := range addresses {
		if first, dup := seen[address]; dup {
			report(field+"["+strconv.Itoa(i)+"]", tagDuplicateAddress, strconv.Itoa(first))
		}

		seen[address] = i
	}
}

// reportDuplicateFlagFiles reports each flag file whose key an earlier one has.
func reportDuplicateFlagFiles(files []RedisFlagFile, report validate.Report) {
	seen := map[string]int{}

	for i, file := range files {
		if first, dup := seen[file.Key]; dup && file.Key != "" {
			report("flagFiles["+strconv.Itoa(i)+"].key", tagDuplicateKey, strconv.Itoa(first))
		}

		seen[file.Key] = i
	}
}

// storeShape: a connection has either addresses or a sentinel setting, never both and never neither.
func storeShape(addresses []string, sentinel *StoreSentinel, report validate.Report) {
	switch {
	case sentinel.IsSet() && len(addresses) > 0:
		report("addresses", tagSentinelAddresses, "")
	case !sentinel.IsSet() && len(addresses) == 0:
		report("addresses", "required", "")
	}
}

func redisRule(conn *RedisConnection, report validate.Report) {
	if conn.Sentinel.IsSet() && conn.Cluster {
		report("cluster", tagSentinelCluster, "")
	}

	storeShape(conn.Addresses, &conn.Sentinel, report)
	reportDuplicateAddresses("addresses", conn.Addresses, report)

	if conn.DB != 0 && (conn.Cluster || len(conn.Addresses) > 1) {
		report("db", tagClusterDB, "")
	}

	reportDuplicateFlagFiles(conn.FlagFiles, report)
}

func valkeyRule(conn *ValkeyConnection, report validate.Report) {
	if conn.Sentinel.IsSet() && conn.ForceSingleClient {
		report("forceSingleClient", tagSentinelSingle, "")
	}

	storeShape(conn.Addresses, &conn.Sentinel, report)
	reportDuplicateAddresses("addresses", conn.Addresses, report)

	if conn.Timeouts != nil && conn.Timeouts.IO != nil {
		ioTimeout := time.Duration(*conn.Timeouts.IO)
		lookup := lookupTimeoutOf(conn.LookupTimeout)
		inRange := ioTimeout >= redisproto.MinConnWriteTimeout && ioTimeout <= redisproto.MaxConnWriteTimeout

		if inRange && ioTimeout < lookup {
			report("timeouts.io", tagIOBelowLookup, lookup.String())
		}
	}

	if conn.DB != 0 && len(conn.Addresses) > 1 {
		report("db", tagClusterDB, "")
	}

	if conn.ForceSingleClient && len(conn.Addresses) > 1 {
		report("forceSingleClient", tagSingleClient, "")
	}

	reportDuplicateFlagFiles(conn.FlagFiles, report)
}

// metricsRule: the cap of the segment labels is a positive number, and it needs the series it caps.
func metricsRule(metrics *Metrics, report validate.Report) {
	switch {
	case metrics.MaxSegmentLabels < 0:
		report("maxSegmentLabels", tagMaxLabelsMin, "")
	case metrics.MaxSegmentLabels > 0 && !metrics.PerSegmentLabels:
		report("maxSegmentLabels", tagMaxLabelsNeed, "")
	}
}

// spanAttributesRule: every header and metadata key of the span attributes can go on a span, and every refused name is
// a header name. The text names the entry and never a value of the request.
func spanAttributesRule(attrs *SpanAttributes, report validate.Report) {
	for i, name := range attrs.RefusedHeaders {
		err := spanattr.CheckName(name)
		if err != nil {
			report("refusedHeaders["+strconv.Itoa(i)+"]", tagSpanAttribute, strconv.Quote(name)+": "+err.Error())
		}
	}

	refusals := attrs.Refusals()

	for i, name := range attrs.RequestHeaders {
		err := refusals.CheckHeader(name)
		if err != nil {
			report("requestHeaders["+strconv.Itoa(i)+"]", tagSpanAttribute, strconv.Quote(name)+": "+err.Error())
		}
	}

	for i, key := range attrs.FlagMetadata {
		err := spanattr.CheckKey(key)
		if err != nil {
			report("flagMetadata["+strconv.Itoa(i)+"]", tagSpanAttribute, strconv.Quote(key)+": "+err.Error())
		}
	}
}

// reportEndpoint reports an endpoint that the object stores do not accept. The text names the rule, never the URL.
func reportEndpoint(endpoint string, report validate.Report) {
	if endpoint == "" {
		return
	}

	err := storekit.ValidCloudEndpoint(endpoint)
	if err != nil {
		report(
			keyEndpoint,
			tagEndpointProblem,
			strings.TrimPrefix(err.Error(), objectstore.ErrInvalidConfig.Error()+": "),
		)
	}
}

func googleRule(conn *GoogleStorageConnection, report validate.Report) {
	reportEndpoint(conn.Endpoint, report)
}

func azureRule(conn *AzureBlobStorageConnection, report validate.Report) {
	reportEndpoint(conn.Endpoint, report)

	if conn.AccountName != "" && !storename.ValidAzureAccountName(conn.AccountName) {
		report("accountName", tagAzureAccount, "")
	}

	if conn.Container != "" && !storename.ValidAzureContainer(conn.Container) {
		report("container", tagAzureContainer, "")
	}
}

// dynamoRule checks the table of a dynamodb connection with the table name rule of DynamoDB. A tag of its own would
// have to be added to the list of the struct-tag linter in .golangci.yml, so the rule is one of the struct.
func dynamoRule(conn *DynamoDBConnection, report validate.Report) {
	if conn.Table != "" && !storename.ValidDynamoTable(conn.Table) {
		report("table", tagDynamoTable, "")
	}
}

// configMapRule: the way to reach the cluster is a kubeconfig file, an endpoint, or the service account of the pod, and
// each way refuses the settings that belong to another.
func configMapRule(conn *KubernetesConfigMapConnection, report validate.Report) {
	caBundle := conn.TLS != nil && conn.TLS.CABundleFile != ""

	switch {
	case conn.Kubeconfig != "":
		if conn.Endpoint != "" {
			report(keyEndpoint, tagKubeconfigServer, "")
		} else if conn.TokenFile != "" {
			report("tokenFile", tagKubeconfigAuth, "")
		}

		if caBundle {
			report("tls.caBundleFile", tagKubeconfigCA, "")
		}

		if conn.TLS != nil && conn.TLS.MinVersion == TLSVersion13 {
			report("tls.minVersion", tagKubeconfigTLS13, "")
		}
	case conn.Context != "":
		report("context", tagContextNoConfig, "")
	case conn.Endpoint != "":
		reportEndpoint(conn.Endpoint, report)
	default:
		if conn.TokenFile != "" {
			report("tokenFile", tagServiceAuth, "")
		}

		if caBundle {
			report("tls.caBundleFile", tagServiceCA, "")
		}
	}
}

// kafkaNetRule: a client certificate needs its key, and the key its certificate.
func kafkaNetRule(network *KafkaNet, report validate.Report) {
	if tls := network.TLS; tls != nil && (tls.CertFile == "") != (tls.KeyFile == "") {
		report("tls", tagKafkaTLSPair, "")
	}
}

// retryRule: the first backoff is not longer than the cap.
func retryRule(retry *ExporterRetry, report validate.Report) {
	if retry.InitialBackoff != nil && retry.MaxBackoff != nil && *retry.InitialBackoff > *retry.MaxBackoff {
		report("initialBackoff", tagBackoffOrder, retry.MaxBackoff.String())
	}
}
