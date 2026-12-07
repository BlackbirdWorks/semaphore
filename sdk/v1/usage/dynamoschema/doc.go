// Package dynamoschema is for the DynamoDB usage store adapter and the DynamoDB usage exporter, not for application
// code: it is what they share, so that an item that one writes is the item that the other reads (the attribute names,
// the partition and sort keys, the escaping of a flag set name inside a key, the bounds on names). It imports nothing
// of the AWS SDK and carries no compatibility promise: import package store for the error classes and the adapter
// package to read.
package dynamoschema
