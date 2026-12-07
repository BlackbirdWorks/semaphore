// Package dynamostore is the flag source of the single DynamoDB table of a connection: a flag file is the set of the
// items with one partition key (v1#<file>), and the store answers with a virtual flag file that it builds from them.
// After the first read it asks only for what changed (see [Store.Get]). It is the only package of the flag sources that
// imports the DynamoDB client.
package dynamostore
