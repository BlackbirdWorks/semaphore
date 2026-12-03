// Package dynamostore is the flag source of a DynamoDB table: a flag file is one table, read with Scan, and the store
// answers with a virtual flag file that it builds from the items of the table (one flag for each item: the attribute
// flag names it, the other attributes are the definition). It is the only package of the flag sources that imports the
// DynamoDB client.
package dynamostore
