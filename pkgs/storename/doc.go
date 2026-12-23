// Package storename checks the names that the datastores of the relay accept: a DynamoDB table, a MongoDB database and
// collection, a PostgreSQL identifier, an Azure Storage account and container, a Kubernetes namespace and ConfigMap
// name. Each check blocks malformed or unsafe names before any call, following each service's rules (the Azure account
// and container checks allow short labels used by local emulators).
package storename
