package bootstrap

const (
	// maxPort is the highest TCP port.
	maxPort = 65535

	// nullTag is the YAML tag of a null scalar.
	nullTag = "!!null"
	// jsonString is the JSON Schema type of a string.
	jsonString = "string"

	authPath = "auth"

	// YAML tags of the scalars.
	tagStr  = "!!str"
	tagInt  = "!!int"
	tagBool = "!!bool"

	keyKafka               = "kafka"
	keyWebhookURL          = "webhookUrl"
	keyAccessKeyID         = "accessKeyId"
	keyTokenFile           = "tokenFile"
	keySecretKey           = "secretAccessKey"
	keyProjectID           = "projectId"
	keyTableName           = "tableName"
	keyFormat              = "format"
	defS3Connection        = "S3Connection"
	defHTTP                = "HTTPConnection"
	defGitHub              = "GitHubConnection"
	defGitLab              = "GitLabConnection"
	defBitbucket           = "BitbucketConnection"
	defGoogleStorage       = "GoogleStorageConnection"
	defAzureBlobStorage    = "AzureBlobStorageConnection"
	defKubernetesConfigMap = "KubernetesConfigMapConnection"
	defMongoDB             = "MongoDBConnection"
	defPostgreSQL          = "PostgreSQLConnection"
	defDynamoDB            = "DynamoDBConnection"
	keyDatabase            = "database"

	keyMeta = "meta"
	keyKind = "kind"
	keyType = "type"
	keyPath = "path"

	keyConnection        = "connection"
	keyReadConnection    = "readConnection"
	keyBucket            = "bucket"
	keyContainer         = "container"
	keyAccountName       = "accountName"
	keySlug              = "repositorySlug"
	keyConnect           = "connect"
	keyEndpointURL       = "endpointUrl"
	keyGoogleCredentials = "googleCredentials"
	keyRoleARN           = "roleArn"
	keyMasked            = "secret"
)
