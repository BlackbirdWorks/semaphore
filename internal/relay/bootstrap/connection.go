package bootstrap

import (
	"context"
	jsonv2 "encoding/json/v2"
	"fmt"
	"reflect"

	"github.com/invopop/jsonschema"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/errlog"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// Connection types.
const (
	TypeS3               = "s3"
	TypeKinesis          = "kinesis"
	TypeSQS              = "sqs"
	TypeRedshift         = "redshift"
	TypeFile             = "file"
	TypeHTTP             = "http"
	TypeGitHub           = "github"
	TypeGitLab           = "gitlab"
	TypeBitbucket        = "bitbucket"
	TypeGoogleStorage    = "googleStorage"
	TypeAzureBlobStorage = "azureBlobStorage"
	// TypeKubernetesConfigMap is a Kubernetes ConfigMap.
	TypeKubernetesConfigMap = "kubernetesConfigMap"
	TypeRedis               = "redis"
	TypeValkey              = "valkey"
	// TypeMongoDB is a MongoDB database: a collection is a flag set.
	TypeMongoDB = "mongodb"
	// TypePostgreSQL is a PostgreSQL database: a table is a flag set.
	TypePostgreSQL = "postgresql"
	// TypeDynamoDB is a DynamoDB table: a table is a flag file.
	TypeDynamoDB = "dynamodb"
)

// Credential types.
const (
	CredentialsChain       = "chain"
	CredentialsStatic      = "static"
	CredentialsAssumeRole  = "assumeRole"
	CredentialsWebIdentity = "webIdentity"
)

// Checksum settings of the S3 client.
const (
	ChecksumWhenSupported = "whenSupported"
	ChecksumWhenRequired  = "whenRequired"
)

// The values of [Startup].
const (
	// StartupWait holds the readiness and the liveness until the start-up check of the connection passed. When the
	// check does not pass inside the startTimeout, the start fails.
	StartupWait Startup = "wait"
	// StartupSkip is the default, and the same as no setting: the relay does not wait, and the start-up check of the
	// connection only reports. It is accepted on every type of connection.
	StartupSkip Startup = "skip"
)

// Connection is a discriminated union on the "type" key: exactly one member is set.
// New connection types are added as one member, one case in [connectionVariant] and one in the validation.
type Connection struct {
	S3       *S3Connection       `json:"-" yaml:"-"`
	Kinesis  *KinesisConnection  `json:"-" yaml:"-"`
	SQS      *SQSConnection      `json:"-" yaml:"-"`
	Redshift *RedshiftConnection `json:"-" yaml:"-"`
	File     *FileConnection     `json:"-" yaml:"-"`
	HTTP     *HTTPConnection     `json:"-" yaml:"-"`
	Cloud    *CloudConnection    `json:"-" yaml:"-"`
	Redis    *RedisConnection    `json:"-" yaml:"-"`
	Valkey   *ValkeyConnection   `json:"-" yaml:"-"`
}

// AWS holds the settings every AWS-family connection shares.
type AWS struct {
	Credentials *Credentials `json:"credentials,omitzero" yaml:"credentials,omitempty"`
	Timeouts    *Timeouts    `json:"timeouts,omitzero"    yaml:"timeouts,omitempty"`
	Retry       *Retry       `json:"retry,omitzero"       yaml:"retry,omitempty"`
	// Client sets more options of the AWS client of this connection: retryMode, useDualStackEndpoint,
	// useFIPSEndpoint, disableRequestCompression, requestMinCompressSizeBytes, and for an s3 connection useAccelerate,
	// useARNRegion and disableMultiRegionAccessPoints; the http key holds the options of the HTTP transport. The
	// decoding is strict and typed. See docs/userguide/reference/connection-client-settings.md.
	Client map[string]any `json:"client,omitempty" validate:"-" yaml:"client,omitempty"`
	// Endpoint overrides the service endpoint, for emulators.
	Endpoint string `json:"endpoint,omitempty" validate:"-" yaml:"endpoint,omitempty"`
	Region   string `json:"region,omitempty"   validate:"-" yaml:"region,omitempty"`
	// CABundleFile is a PEM file of certificate authorities trusted in addition to the system roots.
	CABundleFile string `json:"caBundleFile,omitempty" validate:"-" yaml:"caBundleFile,omitempty"`
}

// Credentials selects how the AWS client authenticates.
type Credentials struct {
	Type            string `json:"type,omitempty"           jsonschema:"default=chain"       validate:"oneof=chain static assumeRole webIdentity" yaml:"type,omitempty"` //nolint:lll // struct tags can not be wrapped
	RoleARN         string `json:"roleArn,omitempty"        validate:"-"                     yaml:"roleArn,omitempty"`
	SessionName     string `json:"sessionName,omitempty"    validate:"-"                     yaml:"sessionName,omitempty"`
	ExternalID      Secret `json:"externalId,omitzero"      yaml:"externalId,omitempty"`
	TokenFile       string `json:"tokenFile,omitempty"      validate:"-"                     yaml:"tokenFile,omitempty"`
	AccessKeyID     Secret `json:"accessKeyId,omitzero"     yaml:"accessKeyId,omitempty"`
	SecretAccessKey Secret `json:"secretAccessKey,omitzero" yaml:"secretAccessKey,omitempty"`
	SessionToken    Secret `json:"sessionToken,omitzero"    yaml:"sessionToken,omitempty"`
}

// Timeouts of the AWS client.
type Timeouts struct {
	// Connect defaults to 10s.
	Connect *Duration `json:"connect,omitempty" validate:"-" yaml:"connect,omitempty"`
	// Request defaults to 30s.
	Request *Duration `json:"request,omitempty" validate:"-" yaml:"request,omitempty"`
}

// Retry settings of the AWS client.
type Retry struct {
	// MaxAttempts defaults to 3.
	MaxAttempts *int `json:"maxAttempts,omitempty" jsonschema:"default=3" validate:"min=1,max=20" yaml:"maxAttempts,omitempty"` //nolint:lll // struct tags can not be wrapped
	// MaxBackoff defaults to 20s.
	MaxBackoff *Duration `json:"maxBackoff,omitempty" validate:"-" yaml:"maxBackoff,omitempty"`
}

// Startup is what the start of the relay does with a connection that has a start-up check: wait for it, and fail
// when it does not pass inside the startTimeout. Absent, the start does not wait: the check only reports.
type Startup string

// KeyOnly reports a connection that cannot be listed (an http, github, gitlab, bitbucket, kubernetesConfigMap or
// mongodb, postgresql or dynamodb one): a flag set file or a flag file is named by its key.
func (c Connection) KeyOnly() bool {
	return c.HTTP != nil || c.Cloud.Repository() || c.Cloud.KubernetesConfigMap() != nil ||
		c.Cloud.MongoDB() != nil || c.Cloud.PostgreSQL() != nil || c.Cloud.DynamoDB() != nil
}

// MaxRequestsPerSecond is the cap on the requests through the connection, zero for none.
func (c Connection) MaxRequestsPerSecond() int {
	var limit *int

	switch {
	case c.S3 != nil:
		limit = c.S3.MaxRequestsPerSecond
	case c.File != nil:
		limit = c.File.MaxRequestsPerSecond
	case c.HTTP != nil:
		limit = c.HTTP.MaxRequestsPerSecond
	case c.Redis != nil:
		limit = c.Redis.MaxRequestsPerSecond
	case c.Valkey != nil:
		limit = c.Valkey.MaxRequestsPerSecond
	default:
		limit = c.Cloud.maxRequests()
	}

	if limit == nil {
		return 0
	}

	return *limit
}

// Type returns the discriminator of the set member, or "" for an empty connection.
func (c Connection) Type() string {
	switch {
	case c.S3 != nil:
		return TypeS3
	case c.Kinesis != nil:
		return TypeKinesis
	case c.SQS != nil:
		return TypeSQS
	case c.Redshift != nil:
		return TypeRedshift
	case c.File != nil:
		return TypeFile
	case c.HTTP != nil:
		return TypeHTTP
	case c.Cloud.typeName() != "":
		return c.Cloud.typeName()
	case c.Redis != nil:
		return TypeRedis
	case c.Valkey != nil:
		return TypeValkey
	}

	return ""
}

// Format implements [fmt.Formatter]: a connection prints its type only, so that no verb reaches a secret of a member
// (fmt does not call the Format method of a field while it prints a value for a verb that does not fit).
func (c Connection) Format(f fmt.State, _ rune) {
	errlog.Debug(context.Background(), "Write", errlog.Err(f.Write([]byte("Connection{"+c.Type()+"}"))))
}

// connectionVariant maps a type name to the Go type of its settings. Types that are planned but not built yet
// give [ErrUnsupportedType], other names give [ErrUnknownType].
func connectionVariant(name string) (reflect.Type, error) {
	switch name {
	case TypeS3:
		return reflect.TypeFor[S3Connection](), nil
	case TypeKinesis:
		return reflect.TypeFor[KinesisConnection](), nil
	case TypeSQS:
		return reflect.TypeFor[SQSConnection](), nil
	case TypeRedshift:
		return reflect.TypeFor[RedshiftConnection](), nil
	case TypeFile:
		return reflect.TypeFor[FileConnection](), nil
	case TypeHTTP:
		return reflect.TypeFor[HTTPConnection](), nil
	case TypeGitHub, TypeGitLab, TypeBitbucket:
		return repositoryVariant(name), nil
	case TypeGoogleStorage, TypeAzureBlobStorage, TypeKubernetesConfigMap, TypeMongoDB, TypePostgreSQL, TypeDynamoDB:
		return storageVariant(name), nil
	case TypeRedis:
		return reflect.TypeFor[RedisConnection](), nil
	case TypeValkey:
		return reflect.TypeFor[ValkeyConnection](), nil
	case "webhook", keyKafka, "postgres", "mysql", "pubsub",
		"bigquery":
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedType, name)
	}

	return nil, fmt.Errorf("%w: %q", ErrUnknownType, name)
}

// UnmarshalYAML implements [yaml.Unmarshaler]: it dispatches on the "type" key.
func (c *Connection) UnmarshalYAML(node *yaml.Node) error {
	name := mappingValue(node, "type")

	t, err := connectionVariant(name)
	if err != nil {
		return err
	}

	switch t {
	case reflect.TypeFor[S3Connection]():
		c.S3 = new(S3Connection)

		return decodeVariant(node, c.S3)
	case reflect.TypeFor[KinesisConnection]():
		c.Kinesis = new(KinesisConnection)

		return decodeVariant(node, c.Kinesis)
	case reflect.TypeFor[SQSConnection]():
		c.SQS = new(SQSConnection)

		return decodeVariant(node, c.SQS)
	case reflect.TypeFor[RedshiftConnection]():
		c.Redshift = new(RedshiftConnection)

		return decodeVariant(node, c.Redshift)
	case reflect.TypeFor[HTTPConnection]():
		c.HTTP = new(HTTPConnection)

		return decodeVariant(node, c.HTTP)
	case reflect.TypeFor[GitHubConnection](), reflect.TypeFor[GitLabConnection](),
		reflect.TypeFor[BitbucketConnection]():
		c.Cloud = &CloudConnection{}

		return c.Cloud.decodeRepository(node, name)
	case reflect.TypeFor[GoogleStorageConnection](), reflect.TypeFor[AzureBlobStorageConnection](),
		reflect.TypeFor[KubernetesConfigMapConnection](), reflect.TypeFor[MongoDBConnection](),
		reflect.TypeFor[PostgreSQLConnection](), reflect.TypeFor[DynamoDBConnection]():
		c.Cloud = &CloudConnection{}

		return c.Cloud.decodeStorage(node, name)
	case reflect.TypeFor[RedisConnection]():
		c.Redis = new(RedisConnection)

		return decodeVariant(node, c.Redis)
	case reflect.TypeFor[ValkeyConnection]():
		c.Valkey = new(ValkeyConnection)

		return decodeVariant(node, c.Valkey)
	default:
		c.File = new(FileConnection)

		return decodeVariant(node, c.File)
	}
}

// MarshalYAML implements [yaml.Marshaler].
func (c Connection) MarshalYAML() (any, error) { //nolint:unparam // yaml.Marshaler signature
	switch {
	case c.S3 != nil:
		return c.S3, nil
	case c.Kinesis != nil:
		return c.Kinesis, nil
	case c.SQS != nil:
		return c.SQS, nil
	case c.Redshift != nil:
		return c.Redshift, nil
	case c.File != nil:
		return c.File, nil
	case c.HTTP != nil:
		return c.HTTP, nil
	case c.Cloud.member() != nil:
		return c.Cloud.member(), nil
	case c.Redis != nil:
		return c.Redis, nil
	case c.Valkey != nil:
		return c.Valkey, nil
	}

	return map[string]string{}, nil
}

// MarshalJSON implements [json.Marshaler] through the YAML form.
func (c Connection) MarshalJSON() ([]byte, error) {
	v, yamlErr := c.MarshalYAML()
	if yamlErr != nil {
		return nil, fmt.Errorf("marshal connection: %w", yamlErr)
	}

	out, err := jsonv2.Marshal(v, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("marshal connection: %w", err)
	}

	return out, nil
}

// JSONSchema is a oneOf over the members, on the "type" discriminator.
func (Connection) JSONSchema() *jsonschema.Schema {
	names := connectionDefs()
	one := make([]*jsonschema.Schema, 0, len(names))

	for _, n := range names {
		one = append(one, &jsonschema.Schema{Ref: "#/$defs/" + n})
	}

	return &jsonschema.Schema{OneOf: one}
}

// connectionDefs are the schema definitions of the members of a connection, in the order of the oneOf.
func connectionDefs() []string {
	return []string{
		defS3Connection,
		"KinesisConnection",
		"SQSConnection",
		"RedshiftConnection",
		"FileConnection",
		defHTTP,
		defGitHub,
		defGitLab,
		defBitbucket,
		defGoogleStorage,
		defAzureBlobStorage,
		defKubernetesConfigMap,
		defRedis,
		defValkey,
		defMongoDB,
		defPostgreSQL,
		defDynamoDB,
	}
}

// Startup returns the start-up setting of the connection: empty for a connection without one.
func (c Connection) Startup() Startup {
	switch {
	case c.Valkey != nil:
		return c.Valkey.Startup
	case c.Redis != nil:
		return c.Redis.Startup
	}

	return ""
}

// aws returns the AWS settings shared by every member, or nil.
func (c Connection) aws() *AWS {
	switch {
	case c.S3 != nil:
		return &c.S3.AWS
	case c.Kinesis != nil:
		return &c.Kinesis.AWS
	case c.SQS != nil:
		return &c.SQS.AWS
	case c.Redshift != nil:
		return &c.Redshift.AWS
	}

	return nil
}

// mappingValue returns the scalar value of key in a mapping node, or "".
func mappingValue(node *yaml.Node, key string) string {
	if node.Kind != yaml.MappingNode {
		return ""
	}

	for i := 0; i+1 < len(node.Content); i += 2 {
		if node.Content[i].Value == key && node.Content[i+1].Kind == yaml.ScalarNode {
			return node.Content[i+1].Value
		}
	}

	return ""
}

// decodeVariant decodes the node into the member of the union, after the walker has checked its keys.
func decodeVariant(node *yaml.Node, member any) error {
	err := node.Decode(member)
	if err != nil {
		return fmt.Errorf("decode connection: %w", err)
	}

	return nil
}

// maxRequests is the request limit of the member, nil for none.
func (c *CloudConnection) maxRequests() *int {
	switch {
	case c.GitHubRepository() != nil:
		return c.GitHub.MaxRequestsPerSecond
	case c.GitLabProject() != nil:
		return c.GitLab.MaxRequestsPerSecond
	case c.BitbucketRepository() != nil:
		return c.Bitbucket.MaxRequestsPerSecond
	case c.GoogleStorage() != nil:
		return c.Google.MaxRequestsPerSecond
	case c.AzureBlobStorage() != nil:
		return c.Azure.MaxRequestsPerSecond
	case c.KubernetesConfigMap() != nil:
		return c.ConfigMap.MaxRequestsPerSecond
	case c.MongoDB() != nil:
		return c.Mongo.MaxRequestsPerSecond
	case c.PostgreSQL() != nil:
		return c.Postgres.MaxRequestsPerSecond
	case c.DynamoDB() != nil:
		return c.Dynamo.MaxRequestsPerSecond
	}

	return nil
}
