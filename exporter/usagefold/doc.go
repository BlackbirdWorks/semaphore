// Package usagefold folds the usage records of an exporter flush (see [exporter.UsageEvent]) into what a keyed
// store writes: per flag set, the counts of each hourly and daily bucket, the newest use of each flag, and the
// instant each bucket expires. It knows nothing of a store: every exporter that writes usage counters calls it and
// turns the typed [Batch] into the commands, rows or documents of its store.
//
// All times are UTC. The bucket of a record is the bucket of its lastUsed instant: a record is one count for a window
// of about a minute and it is not split across an hour or day boundary.
package usagefold
