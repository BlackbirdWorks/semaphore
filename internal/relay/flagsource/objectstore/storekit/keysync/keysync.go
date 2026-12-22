// Package keysync is what the flag stores of string keys (Valkey and Redis) share to read only what changed under a
// prefix of keys, one flag for each key, with no client of a server in it.
//
// Beside the flag keys of a prefix there is a sorted set [SetKey]. Its members are exactly the live flag keys, and the
// score of a member is the time the writer changed it, in milliseconds of the server clock (TIME). A store reads the
// set, its cardinality and the time of the server in one atomic read ([Snapshot]), then only the keys whose score
// differs from the one it holds (the members it wants); [deltaset] in count mode applies them and finds deletions by
// the
// count. Writers keep the set: the relay never writes.
//
// # The writer rule
//
// A writer changes the key and its member, with the score from the clock of the server (TIME). There are two ways.
//
// With a hash tag in the prefix (`{goff}:`, so that the flag keys and the set `{goff}::updated` are in one slot of a
// cluster) one script is atomic, and so is a MULTI/EXEC; in a cluster without the tag the script fails with CROSSSLOT.
// The order inside the script does not matter:
//
//	-- KEYS[1] flag key, KEYS[2] set key (prefix .. ":updated"), ARGV[1] value ("" deletes), ARGV[2] member (the key)
//	if ARGV[1] == "" then
//	  redis.call("ZREM", KEYS[2], ARGV[2]); redis.call("DEL", KEYS[1])
//	else
//	  local t = redis.call("TIME")
//	  redis.call("ZADD", KEYS[2], t[1] * 1000 + math.floor(t[2] / 1000), ARGV[2])
//	  redis.call("SET", KEYS[1], ARGV[1])
//	end
//	return 1
//
// Without the tag (or with no script) a writer sends two commands, and the order is the member first, the key second:
// write is ZADD (score from TIME) then SET, delete is ZREM then DEL. A writer that stops between the two leaves:
//
//   - write of a new flag, ZADD done: a member with no key. The flag is not served (the write did not happen); the
//     count shows an offset of one (WARN once) and deltas go on; the SET is read as soon as it lands: the reader keeps
//     the members whose key was missing (at most 256 for each file, the oldest dropped first, told once for each count)
//     and reads their keys, in the batch of the delta, at every delta, however far the sync mark has moved, until the
//     key appears, the member leaves the set or it has waited for a backstop interval; a dropped or aged one is found
//     by the next full read. The list is memory only.
//   - rewrite, ZADD done: the score moved, the value is the old one, served. A SET that lands within the overlap (2
//     minutes of the server clock) is read again by every delta; one that lands later is seen at the next full read,
//     at most the backstop (10 minutes) after the last one.
//   - delete, ZREM done: a key with no member. The count differs and the pass reads in full: the key is no member and
//     not one the drift scan found, so the flag is gone at once (a drift scan that finds the key before the DEL lands
//     serves it again, with a WARN, until the DEL lands).
//
// The other order is worse and is not supported: SET then ZADD leaves a new key that no delta sees (the count counts
// members only) and a rewrite that no delta sees, both until the backstop; DEL then ZREM leaves a deleted flag served
// until the ZREM lands or the backstop reads the keys.
//
// # What a full read reads, and the drift scan
//
// A full read of a prefix with a usable set takes the keys of the members of the set (one atomic read of the set, then
// the values in batches): its cost is the number of flags, whatever else the database holds (the member keys of
// segments of the keys layout may be millions). The set is an index, not the truth: a key under the prefix that the set
// does not list (one added by hand, or by a writer that keeps only some members) is still served, as it was when every
// full read was a SCAN. To find such keys a drift scan (SCAN MATCH on the prefix, on every primary of a cluster) runs
// at the first full read after the start and then at most once each hour (driftScanEvery, by the elapsed clock). The
// keys it finds are remembered and read by every full read until the next scan, so an unlisted flag does not flicker;
// one that is deleted is gone at the next read, like a listed one. The WARN "keys have no member" is logged once for
// each change of their number.
//
//   - a key that a writer lists (ZADD) is seen by the next poll;
//   - a key under the prefix that nobody lists is seen at the first full read after the hour of the last drift scan: up
//     to one hour plus the interval between full reads (10 minutes) after it was written;
//   - a member whose key is gone is not served; the count of members then differs from the flags, which is logged once
//     and keeps the next passes full reads until the writer repairs the set.
//
// A prefix without a usable set has no index: its keys are found by a SCAN at every pass. That is said once for each
// file in the log, and the stats of the file show it (the cause of the full reads).
//
// # What the set cannot show, and for how long
//
// The count is the count of members, and a delta reads only members whose score moved. A change that does not move
// them is seen at the next full read, which is due every 10 minutes (the stores read the whole file at every pass
// before the set, so this is still a large saving). The bound is 10 minutes for: a flag key evicted by a maxmemory
// policy, expired by a TTL or deleted by hand while its member is left; a writer that crashed or used the wrong order;
// a writer clock, or a failover to a node whose clock is behind, by more than the overlap (2 minutes): a rewrite
// scored older than that is outside the delta. Writers must not give the flag keys a TTL, and the server should not
// evict them (noeviction, or a volatile policy with no TTL on them).
//
// A prefix without the set is read in full at every pass, as before: the set is the opt-in. It costs five more
// commands at each pass (the probe); a prefix whose probe the server refuses (an old ACL) is not probed again before
// the next full read of 10 minutes, so its access log does not fill. A string at the key of the set is not a flag and
// is no set: the file is read in full at every pass, and an error is logged once.
//
// A full read takes the probe before the keys and after them: when they differ a writer was at work, the count of that
// read is not trusted, and the next full read takes it.
package keysync

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"fmt"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

// setSuffix follows the prefix in the key of the sorted set.
const setSuffix = ":updated"

// Member is one member of the sorted set: a flag key and its update time in milliseconds.
type Member struct {
	Key   string
	Score int64
}

// Snapshot is what one atomic read of the set gave: its cardinality, the members from the asked score on, and the
// time of the server.
type Snapshot struct {
	Members []Member
	// Count is the cardinality of the whole set, not of Members.
	Count int
	// StoreNow is the time of the server in Unix milliseconds.
	StoreNow int64
	// Primary says that the node that answered is a primary (ROLE in the same atomic read): a replica, or an answer
	// that does not say, is false, and a full read of such a node may lag.
	Primary bool
}

// SourceFunc adapts plain functions to [Source].
type SourceFunc struct {
	ProbeFunc  func(ctx context.Context, prefix string, since int64) (Snapshot, error)
	ScanFunc   func(ctx context.Context, prefix string) ([]string, error)
	ValuesFunc func(ctx context.Context, keys []string, limit int64, visit func(key string, value []byte) error) error
}

// SetKey is the key of the sorted set of the flag keys under a prefix.
func SetKey(prefix string) string { return prefix + setSuffix }

// Probe implements [Source].
func (f SourceFunc) Probe(ctx context.Context, prefix string, since int64) (Snapshot, error) {
	return f.ProbeFunc(ctx, prefix, since)
}

// Scan implements [Source].
func (f SourceFunc) Scan(ctx context.Context, prefix string) ([]string, error) {
	return f.ScanFunc(ctx, prefix)
}

// Values implements [Source].
func (f SourceFunc) Values(
	ctx context.Context, keys []string, limit int64, visit func(key string, value []byte) error,
) error {
	return f.ValuesFunc(ctx, keys, limit, visit)
}

// present tells whether the set exists: an absent set (and one that was emptied) is no opt-in.
func (s Snapshot) present() bool { return s.Count > 0 }

// scores are the update times by flag name (the key less the prefix) of the members under the prefix.
func (s Snapshot) scores(prefix string) map[string]int64 {
	out := make(map[string]int64, len(s.Members))

	for _, member := range s.Members {
		name, ok := strings.CutPrefix(member.Key, prefix)
		if ok {
			out[name] = member.Score
		}
	}

	return out
}

// wanted are the members whose key a delta must read: one the set does not hold, or whose score differs from the held
// one, or that is newer than the overlap before the time of the server (a rewrite at one score is seen while it is
// recent). The members outside the prefix are no flags. held gives the update time held for a flag name.
func (s Snapshot) wanted(prefix string, overlap time.Duration, held func(name string) (int64, bool)) []Member {
	var out []Member

	for _, member := range s.Members {
		name, ok := strings.CutPrefix(member.Key, prefix)
		if !ok {
			continue
		}

		have, known := held(name)
		if !known || have != member.Score || member.Score <= 0 || member.Score >= s.StoreNow-overlap.Milliseconds() {
			out = append(out, member)
		}
	}

	return out
}

// read is the read a [deltaset.Set] takes: the items, the count of the set and the time of the server.
func (s Snapshot) read(items []deltaset.Item, hasCount bool) deltaset.Read {
	return deltaset.Read{
		Items: items, Count: s.Count, HasCount: hasCount, StoreNow: s.StoreNow, HasStoreNow: s.StoreNow > 0,
	}
}

// definition is the definition of an item from a value: the value compacted. A value that is no JSON is
// [storekit.ErrFlagNotJSON]; the reader then marks the item unreadable and the pass goes on.
func definition(value []byte) (jsontext.Value, error) {
	def := jsontext.Value(bytes.Clone(value))

	err := def.Compact(jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true))
	if err != nil {
		return nil, storekit.ErrFlagNotJSON
	}

	return def, nil
}

// document is the flag file of the live items, sorted as [deltaset.Set.Live] gives them. A document over limit bytes is
// the error of [storekit.FlagDocument.Add].
func document(live []deltaset.Item, limit int64) ([]byte, error) {
	doc := storekit.NewFlagDocument("", limit)

	for _, item := range live {
		err := doc.Add(item.Key, item.Definition)
		if err != nil {
			return nil, fmt.Errorf("flag file: %w", err)
		}
	}

	return doc.Bytes(), nil
}
