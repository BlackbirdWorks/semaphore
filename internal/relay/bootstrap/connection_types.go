package bootstrap

import (
	"net/url"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/dynamokey"
)

// S3Connection is a connection of type s3: one bucket, one endpoint, one credentials identity.
type S3Connection struct {
	AWS          `yaml:",inline"`
	RequestLimit `yaml:",inline"`

	Type   string `json:"type"             jsonschema:"enum=s3" validate:"-"            yaml:"type"`
	Bucket string `json:"bucket,omitempty" validate:"-"         yaml:"bucket,omitempty"`
	// RequestChecksumCalculation is whenSupported (default) or whenRequired.
	RequestChecksumCalculation string `json:"requestChecksumCalculation,omitempty" jsonschema:"default=whenSupported" validate:"oneof=whenSupported whenRequired" yaml:"requestChecksumCalculation,omitempty"` //nolint:lll // struct tags can not be wrapped
	// ResponseChecksumValidation is whenSupported (default) or whenRequired.
	ResponseChecksumValidation string `json:"responseChecksumValidation,omitempty" jsonschema:"default=whenSupported" validate:"oneof=whenSupported whenRequired" yaml:"responseChecksumValidation,omitempty"` //nolint:lll // struct tags can not be wrapped

	PathStyle bool `json:"pathStyle,omitzero" validate:"-" yaml:"pathStyle,omitempty"`
}

// KinesisConnection is a connection of type kinesis.
type KinesisConnection struct {
	AWS `yaml:",inline"`

	Type   string `json:"type"             jsonschema:"enum=kinesis" validate:"-"            yaml:"type"`
	Stream string `json:"stream,omitempty" validate:"-"              yaml:"stream,omitempty"`
}

// SQSConnection is a connection of type sqs.
type SQSConnection struct {
	AWS `yaml:",inline"`

	Type     string `json:"type"               jsonschema:"enum=sqs" validate:"-"              yaml:"type"`
	QueueURL string `json:"queueUrl,omitempty" validate:"-"          yaml:"queueUrl,omitempty"`
}

// RedshiftConnection is a connection of type redshift.
type RedshiftConnection struct {
	AWS `yaml:",inline"`

	Type string `json:"type" jsonschema:"enum=redshift" validate:"-" yaml:"type"`
}

// DynamoDBConnection is a connection of type dynamodb: one region, one endpoint, one credentials identity, one table.
// The table holds the flag files of every flag source of the connection: an item is one flag of one file, read by its
// partition key (see docs/userguide/integrations/retrievers/dynamodb.md). A flag source names the file with
// key: <file>.json.
type DynamoDBConnection struct {
	AWS          `yaml:",inline"`
	RequestLimit `yaml:",inline"`

	// LookupTimeout bounds the requests of the lookups of one evaluation to the dynamic segments in the table. Unset
	// means 100ms. The metadata, version and snapshot reads use timeouts.request.
	LookupTimeout *Duration `json:"lookupTimeout,omitempty" validate:"-" yaml:"lookupTimeout,omitempty"`
	// DAXItemTTL must equal the item TTL of the cluster (its parameter group, 5m by default): a segment that changed is
	// read from the table for max(daxItemTtl, metadata interval) plus one metadata interval and 5s, because DAX may
	// still hold the old item or its absence. Unset means 5m; from 1s to 24h. Only with daxEndpoint.
	DAXItemTTL *Duration `json:"daxItemTtl,omitempty" validate:"-" yaml:"daxItemTtl,omitempty"`

	Type string `json:"type" jsonschema:"enum=dynamodb" validate:"-" yaml:"type"`
	// Table is the name of the table with the partition key pk, the sort key sk and the index changed. Defaults to
	// semaphore_flags.
	Table string `json:"table,omitempty" jsonschema:"default=semaphore_flags" validate:"-" yaml:"table,omitempty"`
	// DAXEndpoint is the endpoint of the DAX (DynamoDB Accelerator) cluster that serves the member lookups of the
	// dynamic segments from its item cache: dax://host:port, daxs://host:port for TLS, or host:port. The flags and
	// every other read stay on DynamoDB. Unset means no DAX. Not with consistentRead: a consistent read is never
	// served by DAX.
	DAXEndpoint string `json:"daxEndpoint,omitempty" validate:"-" yaml:"daxEndpoint,omitempty"`
	// ConsistentRead makes the reads of the dynamic segments that live in the table strongly consistent. An
	// eventually consistent read (the default) costs half and is normally less than a second behind the last write.
	ConsistentRead bool `json:"consistentRead,omitempty" validate:"-" yaml:"consistentRead,omitempty"`
}

// The bounds of daxItemTtl and its default (the default item TTL of a DAX cluster).
const (
	DefaultDAXItemTTL = 5 * time.Minute
	MinDAXItemTTL     = time.Second
	MaxDAXItemTTL     = 24 * time.Hour
)

// validate checks the connection at the path: the settings of every AWS connection, and the region, which a table
// is in.
func (d *DynamoDBConnection) validate(val *validator, path string) {
	val.tagged(path, d)
	val.awsSettings(path, &d.AWS)
	val.require(path+".region", strings.TrimSpace(d.Region) != "", "")
	d.validateDAX(val, path)
}

// validateDAX checks daxEndpoint and daxItemTtl: the endpoint must be a dax:// or daxs:// URL (or host:port) with a
// host, DAX never serves a consistent read, and the TTL only means something with an endpoint.
func (d *DynamoDBConnection) validateDAX(val *validator, path string) {
	if d.DAXEndpoint == "" {
		if d.DAXItemTTL != nil {
			val.failf(path+".daxItemTtl", ErrNotAllowed, "daxItemTtl needs daxEndpoint")
		}

		return
	}

	if !daxEndpointOK(d.DAXEndpoint) {
		val.failf(path+".daxEndpoint", ErrInvalidValue, "expected dax://host:port, daxs://host:port or host:port")
	}

	if d.ConsistentRead {
		val.failf(path+".consistentRead", ErrNotAllowed,
			"consistentRead makes every lookup consistent, which DAX never serves: "+
				"remove daxEndpoint or consistentRead")
	}

	if d.DAXItemTTL != nil {
		ttl := time.Duration(*d.DAXItemTTL)
		if ttl < MinDAXItemTTL || ttl > MaxDAXItemTTL {
			val.failf(path+".daxItemTtl", ErrInvalidValue, "must be between 1s and 24h")
		}
	}
}

// daxEndpointOK reports whether text is a DAX endpoint the client accepts: a dax or daxs URL with a host, or host:port.
func daxEndpointOK(text string) bool {
	if !strings.Contains(text, "://") {
		if !strings.Contains(text, ":") {
			return false // the client needs host:port for an endpoint with no scheme
		}

		text = "dax://" + text
	}

	parsed, err := url.Parse(text)
	if err != nil || parsed.Hostname() == "" || parsed.Path != "" && parsed.Path != "/" || parsed.User != nil {
		return false
	}

	return parsed.Scheme == "dax" || parsed.Scheme == "daxs"
}

// dynamoKeySuffix ends the key of a flag set of a dynamodb connection: the file is the key without it.
const dynamoKeySuffix = ".json"

// keyProblem says why key is no flag set of the connection, or "" for a file name with the .json suffix.
func (*DynamoDBConnection) keyProblem(key string) string {
	name, found := strings.CutSuffix(key, dynamoKeySuffix)

	if !found {
		return "expected <file>" + dynamoKeySuffix + ": a dynamodb connection reads one file as a .json flag file"
	}

	_, err := dynamokey.FilePK(name)
	if err != nil {
		return "the file name is empty, not UTF-8 or too long for a DynamoDB partition key"
	}

	return ""
}
