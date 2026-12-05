package bootstrap

import (
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
	"github.com/blackbirdworks/semaphore/pkgs/validate"
)

// ErrRules is returned when the validation rules of the package cannot be built or run: a mistake of the code, such as
// a tag that nobody registered, never of the file.
var ErrRules = errors.New("validation rules are broken")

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
	tagInlineSecret      = "inline_secret"
	tagEmptySecret       = "empty_secret"
	tagEnvName           = "env_name"
	tagMaxLabelsMin      = "max_segment_labels_min"
	tagMaxLabelsNeed     = "max_segment_labels_needs_series"
	tagCloudKeyJSON      = "cloudkeyjson"
	tagCloudPrefix       = "cloudprefix"
)

// customRule is the sentinel and the text of a tag of this package.
type customRule struct {
	sentinel error
	tag      string
	message  string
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
		{ErrInlineSecret, tagInlineSecret, ""},
		{ErrMissingValue, tagEmptySecret, "empty secret"},
		{ErrInvalidSecret, tagEnvName, "not a valid environment variable name"},
		{ErrInvalidValue, tagMaxLabelsMin, "expected at least 1"},
		{ErrInvalidValue, tagMaxLabelsNeed, "needs observability.metrics.perSegmentLabels: true"},
		{ErrInvalidValue, tagCloudKeyJSON, "expected a clean relative key that ends in .json"},
		{ErrInvalidValue, tagCloudPrefix, "expected a prefix without control characters, at most " +
			strconv.Itoa(storekit.MaxCloudKeyBytes) + " bytes"},
	}
}

// sentinelOf returns the sentinel error of a rule that failed: a missing value for required and filled, the sentinel
// of a custom rule, and an invalid value for every other tag (min, max, oneof, hostport).
func sentinelOf(tag string) error {
	if tag == "required" || tag == "filled" {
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
func newRules() (*validate.Validator, error) {
	rules, err := validate.New()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrRules, err)
	}

	rules.Type(func(field reflect.Value) any { return time.Duration(field.Int()) }, Duration(0))

	err = errors.Join(
		rules.Tag(tagCloudKeyJSON, "", cloudKeyJSON),
		rules.Tag(tagCloudPrefix, "", cloudPrefix),
	)
	if err != nil {
		return nil, err
	}

	for _, rule := range customRules() {
		rules.Message(rule.tag, rule.message)
	}

	validate.Struct(rules, secretRule)
	validate.Struct(rules, tlsRule)
	validate.Struct(rules, sentinelRule)
	validate.Struct(rules, redisRule)
	validate.Struct(rules, valkeyRule)
	validate.Struct(rules, metricsRule)

	return rules, nil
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
	if err != nil {
		v.errs = append(v.errs, &Error{Path: path, Err: ErrRules, Detail: err.Error()})

		return
	}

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
		case item.Tag == tagInlineSecret && v.opts.AllowInlineSecrets:
		case item.Tag == tagEmptySecret && !v.opts.AllowInlineSecrets:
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
		return secretProblem{tag: tagInlineSecret}
	case secret.kind == secretInline && secret.value == "":
		return secretProblem{tag: tagEmptySecret}
	case (secret.kind == secretFromEnv || secret.kind == secretFromEnvB64) && !envNameRE.MatchString(secret.value):
		return secretProblem{key: secret.key(), tag: tagEnvName}
	}

	return secretProblem{}
}

// secretProblem is the rule a secret breaks and the key below the secret to report it at. An empty tag is no problem.
type secretProblem struct {
	key string
	tag string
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
		report("", tagEmptySecret, "")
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

const (
	keyCABundleFile = "caBundleFile"
	keyServerName   = "serverName"
)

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
