// Package ddbglobal is a model of a DynamoDB global table for tests: several replicas (one for each region) of one
// table, each answering UpdateItem, Query and BatchGetItem from its own copy, and a replication of every write to
// the other replicas after a lag, resolved last-writer-wins on the WHOLE item by the time of the write, as global
// tables do.
// Time is a clock that the test moves ([Table.Advance]), so a test needs no sleep. The model understands only the
// update, condition and key expressions of the usage exporter and reader, and says so (a ValidationException) for any
// other.
package ddbglobal
