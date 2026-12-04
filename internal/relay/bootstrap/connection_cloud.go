package bootstrap

import (
	"reflect"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// CloudTimeouts are the timeouts of a googleStorage or azureBlobStorage connection.
type CloudTimeouts struct {
	// Request bounds one Get from the request to the last byte of the body. Defaults to 30s, at most 10m.
	Request *Duration `json:"request,omitempty" yaml:"request,omitempty"`
}

// CloudConnection is the member of a [Connection] of type googleStorage, azureBlobStorage, kubernetesConfigMap,
// mongodb, postgresql, dynamodb, github, gitlab or bitbucket: exactly one of the nine is set. They share one pointer
// so that Connection, which is passed by value, stays small.
type CloudConnection struct {
	Google *GoogleStorageConnection
	Azure  *AzureBlobStorageConnection
	GitHub *GitHubConnection
	GitLab *GitLabConnection
	// Bitbucket is the bitbucket member.
	Bitbucket *BitbucketConnection
	// ConfigMap is the kubernetesConfigMap member.
	ConfigMap *KubernetesConfigMapConnection
	// Mongo is the mongodb member.
	Mongo *MongoDBConnection
	// Postgres is the postgresql member.
	Postgres *PostgreSQLConnection
	// Dynamo is the dynamodb member.
	Dynamo *DynamoDBConnection
}

// DynamoDB returns the dynamodb member, or nil: it is safe on a nil receiver.
func (c *CloudConnection) DynamoDB() *DynamoDBConnection {
	if c == nil {
		return nil
	}

	return c.Dynamo
}

// PostgreSQL returns the postgresql member, or nil: it is safe on a nil receiver.
func (c *CloudConnection) PostgreSQL() *PostgreSQLConnection {
	if c == nil {
		return nil
	}

	return c.Postgres
}

// MongoDB returns the mongodb member, or nil: it is safe on a nil receiver.
func (c *CloudConnection) MongoDB() *MongoDBConnection {
	if c == nil {
		return nil
	}

	return c.Mongo
}

// KubernetesConfigMap returns the kubernetesConfigMap member, or nil: it is safe on a nil receiver.
func (c *CloudConnection) KubernetesConfigMap() *KubernetesConfigMapConnection {
	if c == nil {
		return nil
	}

	return c.ConfigMap
}

// BitbucketRepository returns the bitbucket member, or nil: it is safe on a nil receiver.
func (c *CloudConnection) BitbucketRepository() *BitbucketConnection {
	if c == nil {
		return nil
	}

	return c.Bitbucket
}

// GitLabProject returns the gitlab member, or nil: it is safe on a nil receiver.
func (c *CloudConnection) GitLabProject() *GitLabConnection {
	if c == nil {
		return nil
	}

	return c.GitLab
}

// Repository reports a github, gitlab or bitbucket member: a connection that reads the files of a repository.
func (c *CloudConnection) Repository() bool {
	return c.GitHubRepository() != nil || c.GitLabProject() != nil || c.BitbucketRepository() != nil
}

// repositoryVariant is the Go type of the settings of a github, gitlab or bitbucket connection.
func repositoryVariant(name string) reflect.Type {
	switch name {
	case TypeGitLab:
		return reflect.TypeFor[GitLabConnection]()
	case TypeBitbucket:
		return reflect.TypeFor[BitbucketConnection]()
	}

	return reflect.TypeFor[GitHubConnection]()
}

// GitHubRepository returns the github member, or nil: it is safe on a nil receiver.
func (c *CloudConnection) GitHubRepository() *GitHubConnection {
	if c == nil {
		return nil
	}

	return c.GitHub
}

// GoogleStorage returns the googleStorage member, or nil: it is safe on a nil receiver.
func (c *CloudConnection) GoogleStorage() *GoogleStorageConnection {
	if c == nil {
		return nil
	}

	return c.Google
}

// AzureBlobStorage returns the azureBlobStorage member, or nil: it is safe on a nil receiver.
func (c *CloudConnection) AzureBlobStorage() *AzureBlobStorageConnection {
	if c == nil {
		return nil
	}

	return c.Azure
}

// typeName is the type of the set member, or "" when none is set.
func (c *CloudConnection) typeName() string {
	switch {
	case c.GitHubRepository() != nil:
		return TypeGitHub
	case c.GitLabProject() != nil:
		return TypeGitLab
	case c.BitbucketRepository() != nil:
		return TypeBitbucket
	case c.GoogleStorage() != nil:
		return TypeGoogleStorage
	case c.AzureBlobStorage() != nil:
		return TypeAzureBlobStorage
	case c.KubernetesConfigMap() != nil:
		return TypeKubernetesConfigMap
	case c.MongoDB() != nil:
		return TypeMongoDB
	case c.PostgreSQL() != nil:
		return TypePostgreSQL
	case c.DynamoDB() != nil:
		return TypeDynamoDB
	}

	return ""
}

// member is the set member, or nil when none is set.
func (c *CloudConnection) member() any {
	switch {
	case c.GitHubRepository() != nil:
		return c.GitHub
	case c.GitLabProject() != nil:
		return c.GitLab
	case c.BitbucketRepository() != nil:
		return c.Bitbucket
	case c.GoogleStorage() != nil:
		return c.Google
	case c.AzureBlobStorage() != nil:
		return c.Azure
	case c.KubernetesConfigMap() != nil:
		return c.ConfigMap
	case c.MongoDB() != nil:
		return c.Mongo
	case c.PostgreSQL() != nil:
		return c.Postgres
	case c.DynamoDB() != nil:
		return c.Dynamo
	}

	return nil
}

// GoogleStorageConnection is a connection of type googleStorage: the flag set objects are objects of one
// Google Cloud Storage bucket, read with generation preconditions.
type GoogleStorageConnection struct {
	RequestLimit `yaml:",inline"`

	// Client sets the plain options of the HTTP transport of this connection (maxIdleConns, maxIdleConnsPerHost,
	// maxConnsPerHost, idleConnTimeout, tlsHandshakeTimeout, responseHeaderTimeout, expectContinueTimeout,
	// disableKeepAlives, forceAttemptHTTP2, readBufferSize, writeBufferSize). The decoding is strict and typed; the
	// proxy, the dialer, TLS and the size limits are refused. The retries stay with the relay. See
	// docs/relay-proxy/connection-client-settings.md.
	Client   map[string]any `json:"client,omitempty" yaml:"client,omitempty"`
	Timeouts *CloudTimeouts `json:"timeouts,omitzero" yaml:"timeouts,omitempty"`
	Type     string         `json:"type"              jsonschema:"enum=googleStorage" yaml:"type"`
	Bucket   string         `json:"bucket,omitempty"  yaml:"bucket,omitempty"`
	// Prefix is put before every key, with a slash between. Empty means none.
	Prefix string `json:"prefix,omitempty" yaml:"prefix,omitempty"`
	// Endpoint overrides the JSON API address, for an emulator: https, or http for a loopback host.
	Endpoint string `json:"endpoint,omitempty" yaml:"endpoint,omitempty"`
	// CredentialsJSON is the key file of a service account, as a secret reference. Without it the ambient credentials
	// of the environment are used (application default credentials), or none when endpoint is set.
	CredentialsJSON Secret `json:"credentialsJson,omitzero" yaml:"credentialsJson,omitempty"`
}

// AzureBlobStorageConnection is a connection of type azureBlobStorage: the flag set objects are blobs of
// one container, read with If-None-Match.
type AzureBlobStorageConnection struct {
	RequestLimit `yaml:",inline"`

	// Client sets the plain options of the HTTP transport of this connection (maxIdleConns, maxIdleConnsPerHost,
	// maxConnsPerHost, idleConnTimeout, tlsHandshakeTimeout, responseHeaderTimeout, expectContinueTimeout,
	// disableKeepAlives, forceAttemptHTTP2, readBufferSize, writeBufferSize). The decoding is strict and typed; the
	// proxy, the dialer, TLS and the size limits are refused. The retries stay with the relay. See
	// docs/relay-proxy/connection-client-settings.md.
	Client      map[string]any `json:"client,omitempty" yaml:"client,omitempty"`
	Timeouts    *CloudTimeouts `json:"timeouts,omitzero"     yaml:"timeouts,omitempty"`
	Type        string         `json:"type"                  jsonschema:"enum=azureBlobStorage" yaml:"type"`
	AccountName string         `json:"accountName,omitempty" yaml:"accountName,omitempty"`
	Container   string         `json:"container,omitempty"   yaml:"container,omitempty"`
	// Prefix is put before every key, with a slash between. Empty means none.
	Prefix string `json:"prefix,omitempty" yaml:"prefix,omitempty"`
	// Endpoint overrides the address of the blob service, for an emulator or a private endpoint: https, or http for a
	// loopback host. Default https://<accountName>.blob.core.windows.net.
	Endpoint string `json:"endpoint,omitempty" yaml:"endpoint,omitempty"`
	// AccountKey is the shared key of the account, as a secret reference. Without it the default Azure credential chain
	// of the environment is used.
	AccountKey Secret `json:"accountKey,omitzero" yaml:"accountKey,omitempty"`
}

func (t *CloudTimeouts) applyDefaults() *CloudTimeouts {
	if t == nil {
		t = &CloudTimeouts{}
	}

	t.Request = orDefault(t.Request, Duration(storekit.DefaultCloudRequestTimeout))

	return t
}

func (g *GoogleStorageConnection) applyDefaults() { g.Timeouts = g.Timeouts.applyDefaults() }

func (a *AzureBlobStorageConnection) applyDefaults() { a.Timeouts = a.Timeouts.applyDefaults() }

// validateCloud checks the settings the two connection types share.
func validateCloud(val *validator, path, prefix, endpoint string, timeouts *CloudTimeouts, key Secret, keyName string) {
	if !storekit.ValidCloudPrefix(prefix) {
		val.failf(path+".prefix", ErrInvalidValue, "expected a clean relative path")
	}

	if endpoint != "" {
		err := storekit.ValidCloudEndpoint(endpoint)
		if err != nil {
			// the message names the rule, never the URL
			val.failf(path+".endpoint", ErrInvalidValue, "%s",
				strings.TrimPrefix(err.Error(), objectstore.ErrInvalidConfig.Error()+": "))
		}
	}

	if timeouts != nil && timeouts.Request != nil &&
		time.Duration(*timeouts.Request) > storekit.MaxCloudRequestTimeout {
		val.failf(
			path+".timeouts.request",
			ErrInvalidValue,
			"expected at most %s",
			storekit.MaxCloudRequestTimeout,
		)
	}

	val.secret(path+"."+keyName, key)
}

func (g *GoogleStorageConnection) validate(val *validator, path string) {
	val.require(path+".bucket", strings.TrimSpace(g.Bucket) != "", "")
	validateCloud(val, path, g.Prefix, g.Endpoint, g.Timeouts, g.CredentialsJSON, "credentialsJson")
}

func (a *AzureBlobStorageConnection) validate(val *validator, path string) {
	val.require(path+".accountName", strings.TrimSpace(a.AccountName) != "", "")
	val.require(path+".container", strings.TrimSpace(a.Container) != "", "")
	validateCloud(val, path, a.Prefix, a.Endpoint, a.Timeouts, a.AccountKey, "accountKey")
}

// storageVariant is the Go type of the settings of a googleStorage, azureBlobStorage, kubernetesConfigMap, mongodb or
// postgresql connection.
func storageVariant(name string) reflect.Type {
	switch name {
	case TypeAzureBlobStorage:
		return reflect.TypeFor[AzureBlobStorageConnection]()
	case TypeKubernetesConfigMap:
		return reflect.TypeFor[KubernetesConfigMapConnection]()
	case TypeMongoDB:
		return reflect.TypeFor[MongoDBConnection]()
	case TypePostgreSQL:
		return reflect.TypeFor[PostgreSQLConnection]()
	case TypeDynamoDB:
		return reflect.TypeFor[DynamoDBConnection]()
	}

	return reflect.TypeFor[GoogleStorageConnection]()
}

// decodeStorage sets the googleStorage, azureBlobStorage, kubernetesConfigMap or mongodb member from the node.
func (c *CloudConnection) decodeStorage(node *yaml.Node, name string) error {
	switch name {
	case TypeAzureBlobStorage:
		c.Azure = new(AzureBlobStorageConnection)

		return decodeVariant(node, c.Azure)
	case TypeKubernetesConfigMap:
		c.ConfigMap = new(KubernetesConfigMapConnection)

		return decodeVariant(node, c.ConfigMap)
	case TypeMongoDB:
		c.Mongo = new(MongoDBConnection)

		return decodeVariant(node, c.Mongo)
	case TypePostgreSQL:
		c.Postgres = new(PostgreSQLConnection)

		return decodeVariant(node, c.Postgres)
	case TypeDynamoDB:
		c.Dynamo = new(DynamoDBConnection)

		return decodeVariant(node, c.Dynamo)
	}

	c.Google = new(GoogleStorageConnection)

	return decodeVariant(node, c.Google)
}

// applyDefaults gives the member that is set its defaults. It is safe on a nil receiver.
func (c *CloudConnection) applyDefaults() {
	switch {
	case c == nil:
	case c.GitHub != nil:
		c.GitHub.applyDefaults()
	case c.GitLab != nil:
		c.GitLab.applyDefaults()
	case c.Bitbucket != nil:
		c.Bitbucket.applyDefaults()
	case c.Google != nil:
		c.Google.applyDefaults()
	case c.Azure != nil:
		c.Azure.applyDefaults()
	case c.ConfigMap != nil:
		c.ConfigMap.applyDefaults()
	case c.Mongo != nil:
		c.Mongo.applyDefaults()
	case c.Postgres != nil:
		c.Postgres.applyDefaults()
	case c.Dynamo != nil:
		c.Dynamo.AWS.applyDefaults()
	}
}

// validateStorage checks the googleStorage, azureBlobStorage, kubernetesConfigMap or mongodb member at the path, and
// reports
// whether there was one.
func (c *CloudConnection) validateStorage(val *validator, path string) bool {
	switch {
	case c.GoogleStorage() != nil:
		c.Google.validate(val, path)
	case c.AzureBlobStorage() != nil:
		c.Azure.validate(val, path)
	case c.KubernetesConfigMap() != nil:
		c.ConfigMap.validate(val, path)
	case c.MongoDB() != nil:
		c.Mongo.validate(val, path)
	case c.PostgreSQL() != nil:
		c.Postgres.validate(val, path)
	case c.DynamoDB() != nil:
		c.Dynamo.validate(val, path)
	default:
		return false
	}

	return true
}

// decodeRepository sets the github, gitlab or bitbucket member from the node.
func (c *CloudConnection) decodeRepository(node *yaml.Node, name string) error {
	switch name {
	case TypeGitLab:
		c.GitLab = new(GitLabConnection)

		return decodeVariant(node, c.GitLab)
	case TypeBitbucket:
		c.Bitbucket = new(BitbucketConnection)

		return decodeVariant(node, c.Bitbucket)
	}

	c.GitHub = new(GitHubConnection)

	return decodeVariant(node, c.GitHub)
}

// validateRepository checks the github, gitlab or bitbucket member at the path.
func (c *CloudConnection) validateRepository(val *validator, path string) {
	switch {
	case c.GitLab != nil:
		c.GitLab.validate(val, path)
	case c.Bitbucket != nil:
		c.Bitbucket.validate(val, path)
	default:
		c.GitHub.validate(val, path)
	}
}
