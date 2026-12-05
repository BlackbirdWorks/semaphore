// Package usage reads the flag usage counts that the relay's `valkey` usage exporter writes to Valkey. A control plane
// can import it and call Valkey directly, without running the relay; the relay's ops API is a thin layer over the same
// package, so both give the same answers.
//
// # Layout of the store (a compatibility contract of /v1)
//
// For a flag set `tenant` and the default prefix `semaphore:usage` the exporter writes, all in UTC:
//
//	semaphore:usage:{tenant}:h:2026-12-09T14   hash flagKey -> count of that hour
//	semaphore:usage:{tenant}:d:2026-12-09      hash flagKey -> count of that day
//	semaphore:usage:{tenant}:last              sorted set flagKey -> last use (Unix seconds)
//
// The flag set name is escaped inside the braces (see [Layout]); the braces are a hash tag, so every key of one
// flag set lives in one cluster slot and a call needs one pipeline. This package is the one definition of that
// layout: the exporter builds its keys with [Layout], and the reader reads with it.
//
// # Queries
//
// All instants are UTC; a time in another zone is converted. A period is [from, to): from included, to excluded.
//
//   - [Reader.Total]: one flag over a period.
//   - [Reader.Totals]: many flags, or every flag seen in the period when no key is named.
//   - [Reader.Series]: per flag and bucket, zero-filled.
//   - [Reader.LastUsed]: last use of named flags or of every flag.
//   - [Reader.UnusedSince]: flags last used before an instant, a page at a time; [Reader.NeverUsed] adds the flags
//     the caller knows that the store has never seen.
//
// There is no query for the list of flag sets: that would need KEYS or an unbounded SCAN on a shared store. The caller
// knows its flag sets.
//
// # Which buckets answer a period
//
// A period that is not aligned is rounded OUTWARD to whole hours (and to whole days when only daily buckets can
// answer); the result names the effective [Period]. Whole UTC days inside the period are read from the daily buckets,
// the partial edges from hourly buckets. When the writer's retention is told to the reader with
// [WithHourlyRetention] and [WithDailyRetention], the reader picks a resolution that exists: hourly buckets off or
// the edge hours already expired makes the period round outward to days and [Result.Resolution] says so. A resolution
// that cannot answer at all returns [ErrResolutionUnavailable].
//
// # What a zero means
//
// A bucket that expired and a bucket with no use look the same in the store: a missing key. The reader does not know
// the writer's retention unless told. With the retention told, [Result.Partial] is true when the period reaches back
// to a bucket that may already be gone; without it, a zero near or beyond the retention may be missing data. Never read
// a zero older than the writer's retention as "unused": use [Reader.LastUsed] for that.
//
// # Cost
//
// Named flags: one pipelined round trip for the call, one HMGET per bucket and 1,000 flags. Whole set: HSCAN pages of
// 1,000 fields, many buckets of the same round together (at most 32 buckets at once), so memory is bounded by the
// distinct flags in the answer, not by the hash sizes. The number of buckets of a call is (hours at the edges) +
// (whole days): a 7 day hourly series is 168 buckets, and a call costs about hours x flags values. The package sets no
// limit on the size of a period or of a flag list: that is the caller's decision.
//
// The package never closes the client and adds no spans: the caller's client carries the instrumentation.
package usage
