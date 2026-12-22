package dynamoschema

import (
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// The attributes of the items. pk and sk are the key of the table; gpk and gsk are the key of the index [LastIndex],
// and only the items of last uses have them, so the index holds no counter. A packed counter item (see [HourPK]) has
// [AttrCounts] (flag key to the total of one writer), [AttrVersion] and [AttrExp]; a shared counter item of earlier
// versions has [AttrN] and [AttrExp].
const (
	AttrPK      = "pk"
	AttrSK      = "sk"
	AttrN       = "n"
	AttrCounts  = "c"
	AttrVersion = "v"
	AttrAt      = "at"
	AttrExp     = "exp"
	AttrPass    = "pass"
	// AttrGen is the token of one write of a shard aggregate: every part of one write has the same, and no two writes
	// do (the time has a resolution of a second, two folds can share it).
	AttrGen = "gen"
	// AttrParts is the attribute of a shard aggregate that holds the number of parts of the shard in the write that
	// made it.
	AttrParts = "parts"
	AttrFinal = "final"
	// AttrConfirmed is the attribute of the marker that says the confirm pass ran: nothing folds the bucket after it.
	AttrConfirmed = "confirmed"
	AttrUntil     = "until"
	AttrGPK       = "gpk"
	AttrGSK       = "gsk"
)

// LastIndex is the name of the global secondary index on gpk and gsk.
const LastIndex = "last-index"

// DefaultTable is the table name that an empty one stands for.
const DefaultTable = "semaphore_usage"

// Limits of DynamoDB that the names must keep: a partition key of 2,048 bytes, and a sort key of 1,024 bytes, also
// the one of an index.
const (
	maxPartitionKey = 2048
	maxSortKey      = 1024
)

// gsKeyPad is the width of the time in a [LastGSK]: an int64 has at most 19 digits, and a spare one keeps the width a
// round number.
const gsKeyPad = 20

// MaxFlagBytes is the longest flag key that is stored: a counter holds the flag key as the name of an entry of a map,
// and a last use holds it in the sort key of the index (the time, a separator and the flag key within the 1,024 bytes
// of a sort key), which is the shorter bound. Shared counters of earlier versions had the same bound.
const MaxFlagBytes = maxSortKey - 1 - gsKeyPad

// Shards is the number of partitions of the counters of one bucket: a flag is in the partition [Shard] names.
const Shards = 256

const (
	// legacyVersion is the version of the counters that all relays shared (written with ADD): still read, never
	// written.
	legacyVersion = "u1"
	// version is the version of the packed counters: one item for each writer, bucket and shard, with the totals of
	// many flags in a map. The unreleased version "u2" (one item for each flag and writer) is gone and not read.
	version     = "u3"
	lastVersion = "u1"
	aggVersion  = "u4"
	sep         = "#"
	lastTag     = "last"
	hourTag     = "h"
	dayTag      = "d"
	hourForm    = "2006-01-02T15"
	dayForm     = "2006-01-02"
)

// longestPrefix is the longest part of a partition key that is not the flag set: the version, the resolution, the
// longest time (a five digit year, to be safe) and the separators.
const longestPrefix = len(version+sep+hourTag+sep) + len("12345-01-02T15") + len(sep) + len(sep) + shardWidth

// shardWidth is the length of the shard in a partition key: two hexadecimal digits.
const shardWidth = 2

// hexPairs is the name of every shard, one after the other: Shard gives a part of it, with no allocation.
const hexPairs = "" +
	"000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f" +
	"202122232425262728292a2b2c2d2e2f303132333435363738393a3b3c3d3e3f" +
	"404142434445464748494a4b4c4d4e4f505152535455565758595a5b5c5d5e5f" +
	"606162636465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f" +
	"808182838485868788898a8b8c8d8e8f909192939495969798999a9b9c9d9e9f" +
	"a0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebf" +
	"c0c1c2c3c4c5c6c7c8c9cacbcccdcecfd0d1d2d3d4d5d6d7d8d9dadbdcdddedf" +
	"e0e1e2e3e4e5e6e7e8e9eaebecedeeeff0f1f2f3f4f5f6f7f8f9fafbfcfdfeff"

// The times that fix when the roll-up may fold a bucket. The exporter and the roll-up read them from here, so that
// they cannot drift: the exporter keeps the running totals of a bucket for [Lateness] after its end, drops what it
// could not write after [MaxDirtyAge] and writes nothing for a bucket that ended longer ago than that, and the roll-up
// waits for them (and for [SealDelay] and [ReplicationMargin]) before its first and its final pass.
const (
	// Lateness is how long after its end a bucket keeps the running totals of a writer.
	Lateness = time.Hour
	// MaxDirtyAge is how long after the end of its bucket a writer may still write a total: older than that, a record
	// is dropped and counted, and a total that is not written yet is dropped.
	MaxDirtyAge = 24 * time.Hour
	// RetryInterval is how often the background loop of a relay looks for totals that are not written yet and for
	// seals that are due: the exporter's default interval.
	RetryInterval = time.Minute
	// SealAttempts is the number of passes of that loop that a relay is given to seal a closed bucket: the first one
	// finds the seal due, and each failed write is tried again by the next.
	SealAttempts = 5
	// SealDelay is the time a relay needs, after a bucket closes, to write its last totals: [SealAttempts] passes of
	// the background loop.
	SealDelay = SealAttempts * RetryInterval
	// ReplicationMargin is the time that a write of one region of a global table is given to reach the others.
	ReplicationMargin = 15 * time.Minute
)

// The passes of the roll-up over one bucket. A relay runs the highest pass that is due and that the marker does not
// cover (see [PassDue]); the marker's pass number says which passes ran.
//
//	pass 1  [PassFirst]    at [FirstPassAt]: bucket end + lateness + seal delay + replication margin
//	pass 2  [PassSecond]   at [SecondPassAt]: bucket end + 6 h
//	pass 3  [PassFinal]    at [FinalPassAt]: bucket end + the age cap + seal delay + replication margin; sets final
//	pass 4  [PassConfirm]  at [ConfirmPassAt]: [FinalPassAt] + 1 h; runs although the marker says final; sets confirmed
const (
	PassFirst   = 1
	PassSecond  = 2
	PassFinal   = 3
	PassConfirm = 4
)

const (
	// SecondPassAge is how long after the end of its bucket the second pass is due.
	SecondPassAge = 6 * time.Hour
	// ConfirmDelay is how long after the final pass the confirm pass is due: the time a replication backlog of the
	// final pass has to clear. A replication outage longer than that leaves the final aggregates as the regions wrote
	// them; the command line (`usage rollup --force`) folds the window again.
	ConfirmDelay = time.Hour
)

// FirstPassAge is how long after its end a bucket is due for its first pass.
const FirstPassAge = Lateness + SealDelay + ReplicationMargin

// RollUpSlack is the time that a round of the roll-up looks back beyond the last pass of a bucket, so that a relay
// that was down (or a pass that kept failing) is made up for.
const RollUpSlack = 24 * time.Hour

// RollUpHorizon is how long after its end a bucket stays in the rounds of the roll-up.
const RollUpHorizon = MaxDirtyAge + SealDelay + ReplicationMargin + ConfirmDelay + RollUpSlack

// MarkerSK is the sort key of the marker of a folded bucket, the first item of its aggregate partition. A shard
// aggregate has the sort key [AggShardSK] (two hexadecimal digits, then optionally a part), which never starts with
// "!".
const MarkerSK = "!"

// ClaimSK is the sort key of the claim item of a bucket, in its aggregate partition: after the marker and before every
// flag item (it starts with the byte of the marker, which no flag item does). A relay that is about to fold the bucket
// puts the time until which it does in [AttrUntil]; the claim only saves the other relays the work, the fold does
// not depend on it.
const ClaimSK = "!c"

// ClaimLife is how long a claim of a bucket lasts: a relay that finds a live claim leaves the bucket alone for that
// long.
const ClaimLife = 10 * time.Minute

// MaxItemBytes is the size budget of one item with a map of flag totals: DynamoDB refuses an item over 400 KB, and what
// would pass this budget goes to a further item. The room up to the limit is for the growth of the totals and for the
// estimate of the sizes.
const MaxItemBytes = 300 * 1024

// EntryOverhead is the overhead of one entry of a map of totals in the estimate of its size.
const EntryOverhead = 3

// aggBase is the estimate of the size of an aggregate item with no flag: its keys and the fixed attributes.
const aggBase = maxPartitionKey + 256

// escape writes the characters that the key syntax uses in their percent form ("%" first, so that the "%" of an escape
// is not escaped again), so that two flag sets never make the same key.
func escape(name string) string {
	return strings.ReplaceAll(strings.ReplaceAll(name, "%", "%25"), "#", "%23")
}

// Shard is the shard of a flag key: two lowercase hexadecimal digits of the FNV-1a hash (32 bits) of the key, modulo
// [Shards]. The writer of a counter and the reader use this one function, and its values are part of the stored
// format: changing it makes the stored counters unreachable.
func Shard(flag string) string {
	const (
		offset = 2166136261 // the FNV-1a offset basis (32 bits)
		prime  = 16777619   // the FNV-1a prime (32 bits)
	)

	hash := uint32(offset)

	for i := range len(flag) {
		hash = (hash ^ uint32(flag[i])) * prime
	}

	at := hash % Shards * shardWidth

	return hexPairs[at : at+shardWidth]
}

// ShardNames is every shard, in order: a read of a whole flag set queries each of them.
func ShardNames() []string {
	out := make([]string, Shards)
	for i := range out {
		out[i] = shardName(i)
	}

	return out
}

func shardName(i int) string { return fmt.Sprintf("%0*x", shardWidth, i) }

// HourPK is the partition key of the counters of one shard (see [Shard]) of the hour that starts at start (UTC) in a
// flag set: one item for each writer (more than one when the totals of the writer do not fit one item, see
// [CounterSK]). The flag set is escaped ("#" and "%"), so that no flag set can make the key of another.
func HourPK(flagSet string, start time.Time, shard string) string {
	return version + sep + hourTag + sep + start.UTC().Format(hourForm) + sep + escape(flagSet) + sep + shard
}

// DayPK is the partition key of the counters of one shard of the day that starts at start (UTC) in a flag set.
func DayPK(flagSet string, start time.Time, shard string) string {
	return version + sep + dayTag + sep + start.UTC().Format(dayForm) + sep + escape(flagSet) + sep + shard
}

// CounterSK is the sort key of a counter item: the writer (32 hexadecimal digits) for the first item of a writer in a
// shard, and the writer, a separator and the number of the part when the totals of the writer in that shard do not fit
// one item. A reader never parses it: it sums every item of the partition.
func CounterSK(writer string, part int) string {
	if part <= 0 {
		return writer
	}

	return writer + sep + strconv.Itoa(part)
}

// LegacyHourPK is the partition key of the counters of the hour that earlier versions wrote: one item for each flag,
// shared by all writers, the sort key is the flag key. It is read and never written.
func LegacyHourPK(flagSet string, start time.Time) string {
	return legacyVersion + sep + hourTag + sep + start.UTC().Format(hourForm) + sep + escape(flagSet)
}

// LegacyDayPK is the partition key of the counters of the day that earlier versions wrote; see [LegacyHourPK].
func LegacyDayPK(flagSet string, start time.Time) string {
	return legacyVersion + sep + dayTag + sep + start.UTC().Format(dayForm) + sep + escape(flagSet)
}

// LastPK is the partition key of the last uses of a flag set; the sort key is the flag key.
func LastPK(flagSet string) string {
	return lastVersion + sep + lastTag + sep + escape(flagSet)
}

// LastGSK is the sort key of the index for a last use: the time in Unix seconds, zero padded to a fixed width, a
// separator and the flag key, so that the bytewise order of the keys is the order of (time, flag key). It is false for
// a time before the epoch, which the fixed width cannot order.
func LastGSK(at int64, flag string) (string, bool) {
	if at < 0 {
		return "", false
	}

	return fmt.Sprintf("%0*d", gsKeyPad, at) + sep + flag, true
}

// HoldableFlag reports whether a flag key can be stored: not empty, valid UTF-8, and at most [MaxFlagBytes] bytes, so
// that the sort key of the index of its last use fits. The exporter leaves any other flag out, so none is ever stored.
func HoldableFlag(flag string) bool {
	return flag != "" && len(flag) <= MaxFlagBytes && utf8.ValidString(flag)
}

// HoldableSet reports whether a flag set name can be stored: valid UTF-8, at most 1,024 bytes (the bound of the other
// usage stores), and a partition key made of it (escaped, after the longest prefix) of at most 2,048 bytes. An empty
// name is held: the key has its prefix.
func HoldableSet(flagSet string) bool {
	return len(flagSet) <= maxSortKey && utf8.ValidString(flagSet) &&
		len(escape(flagSet))+longestPrefix <= maxPartitionKey
}

// FirstPassAt is the time from which the roll-up folds a bucket that ends at end for the first time: every writer has
// sealed it, and what they wrote has reached every region.
func FirstPassAt(end time.Time) time.Time { return end.Add(FirstPassAge) }

// SecondPassAt is the time of the second pass of a bucket that ends at end.
func SecondPassAt(end time.Time) time.Time { return end.Add(SecondPassAge) }

// FinalPassAt is the time from which the roll-up folds a bucket for the last time but one: no writer writes it any
// more, and the pass marks the aggregates final.
func FinalPassAt(end time.Time) time.Time {
	return end.Add(MaxDirtyAge + SealDelay + ReplicationMargin)
}

// ConfirmPassAt is the time of the confirm pass: it folds the bucket again on the converged table, and marks it
// confirmed.
func ConfirmPassAt(end time.Time) time.Time { return FinalPassAt(end).Add(ConfirmDelay) }

// PassDue is the highest pass of a bucket that ends at end that is due at now; zero when none is.
func PassDue(end, now time.Time) int {
	switch {
	case !now.Before(ConfirmPassAt(end)):
		return PassConfirm
	case !now.Before(FinalPassAt(end)):
		return PassFinal
	case !now.Before(SecondPassAt(end)):
		return PassSecond
	case !now.Before(FirstPassAt(end)):
		return PassFirst
	default:
		return 0
	}
}

// AggHourPK is the partition key of the aggregates of the hour that starts at start in a flag set: one item for each
// shard ([AggShardSK], more than one when its totals do not fit one item), and the bookkeeping items of the roll-up
// ([MarkerSK], [ClaimSK]).
func AggHourPK(flagSet string, start time.Time) string {
	return aggVersion + sep + hourTag + sep + start.UTC().Format(hourForm) + sep + escape(flagSet)
}

// AggDayPK is the partition key of the aggregates of the day that starts at start; see [AggHourPK].
func AggDayPK(flagSet string, start time.Time) string {
	return aggVersion + sep + dayTag + sep + start.UTC().Format(dayForm) + sep + escape(flagSet)
}

// AggShardSK is the sort key of part of the aggregate of a shard: the shard for the first part, the shard, a separator
// and the number of the part for the others. One item is a complete answer for its shard when the shard has one part;
// with more, the answer is complete when every part up to the first part's [AttrParts] is there with the same
// [AttrGen].
func AggShardSK(shard string, part int) string {
	if part <= 0 {
		return shard
	}

	return shard + sep + strconv.Itoa(part)
}

// ParseAggShardSK is the shard and the part of a sort key made by [AggShardSK]; false for any other key (the marker,
// the claim).
func ParseAggShardSK(sortKey string) (string, int, bool) {
	shard, rest, split := strings.Cut(sortKey, sep)
	if len(shard) != shardWidth || strings.Trim(shard, "0123456789abcdef") != "" {
		return "", 0, false
	}

	if !split {
		return shard, 0, true
	}

	part, err := strconv.Atoi(rest)
	if err != nil || part <= 0 || strconv.Itoa(part) != rest {
		return "", 0, false
	}

	return shard, part, true
}

// EntrySize is the size of one flag in a map of totals: its key, the digits of its total and the overhead of an entry.
func EntrySize(flag string, count int64) int {
	return len(flag) + len(strconv.FormatInt(count, 10)) + EntryOverhead
}

// SplitTotals cuts the totals of a shard into the maps of its parts: the flags in order, each map within
// [MaxItemBytes]. It is a function of the totals only, so that a write is deterministic. There is always at least one
// map (an empty one for no flags). A single entry cannot be cut: a flag whose key alone is over [MaxItemBytes] makes a
// part that is too big, so the caller passes only keys that pass [HoldableFlag] (the roller does).
func SplitTotals(totals map[string]int64) []map[string]int64 {
	flags := slices.Sorted(maps.Keys(totals))

	parts := []map[string]int64{{}}
	size := aggBase

	for _, flag := range flags {
		entry := EntrySize(flag, totals[flag])

		if size+entry > MaxItemBytes && len(parts[len(parts)-1]) > 0 {
			parts = append(parts, map[string]int64{})
			size = aggBase
		}

		parts[len(parts)-1][flag] = totals[flag]
		size += entry
	}

	return parts
}
