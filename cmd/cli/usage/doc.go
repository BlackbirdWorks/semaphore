// Package usage is the semaphore-cli usage command group: rollup folds the closed usage buckets of a DynamoDB table
// into one aggregate item per shard, for the operator who turns the relay's own roll-up off, or who backfills buckets
// that no relay remembers. It prints counts only: no flag key is printed or logged.
package usage
