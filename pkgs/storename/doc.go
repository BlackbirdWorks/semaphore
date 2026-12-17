// Package storename checks the names that the datastores of the relay accept: a DynamoDB table, a MongoDB database and
// collection, a PostgreSQL identifier, a Kubernetes namespace and ConfigMap name. Each check follows the rules of the
// service, so a name that passes is a name the service takes, and a name that fails is refused before any call.
package storename
