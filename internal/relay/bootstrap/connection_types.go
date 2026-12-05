package bootstrap

import (
	"strings"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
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

// DynamoDBConnection is a connection of type dynamodb: one region, one endpoint, one credentials identity. A flag file
// is one table, read with Scan: an item is one flag (the attribute flag holds its name, the other attributes are the
// definition). A flag source names the table with key: <table>.json.
type DynamoDBConnection struct {
	AWS          `yaml:",inline"`
	RequestLimit `yaml:",inline"`

	Type string `json:"type" jsonschema:"enum=dynamodb" validate:"-" yaml:"type"`
}

// validate checks the connection at the path: the settings of every AWS connection, and the region, which a table
// is in.
func (d *DynamoDBConnection) validate(val *validator, path string) {
	val.tagged(path, d)
	val.awsSettings(path, &d.AWS)
	val.require(path+".region", strings.TrimSpace(d.Region) != "", "")
}

// dynamoKeySuffix ends the key of a flag set of a dynamodb connection: the table is the key without it.
const dynamoKeySuffix = ".json"

// keyProblem says why key is no flag set of the connection, or "" for a table name with the .json suffix.
func (*DynamoDBConnection) keyProblem(key string) string {
	name, found := strings.CutSuffix(key, dynamoKeySuffix)

	switch {
	case !found:
		return "expected <table>" + dynamoKeySuffix + ": a dynamodb connection reads one table as a .json flag file"
	case !storekit.ValidDynamoTable(name):
		return "the table is not a valid DynamoDB table name"
	}

	return ""
}
