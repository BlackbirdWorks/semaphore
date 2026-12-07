// Package keysync is what the flag stores of string keys (Valkey and Redis) share to read only what changed under a
// prefix of keys, one flag for each key, with no client of a server in it.
//
// Beside the flag keys of a prefix there is a sorted set [SetKey]. Its members are exactly the live flag keys, and the
// score of a member is the time the writer changed it, in milliseconds of the server clock (TIME). A store reads the
// set, its cardinality and the time of the server in one atomic read ([Snapshot]), then only the keys whose score
// differs from the one it holds ([Snapshot.Wanted]); [deltaset] in count mode applies them and finds deletions by the
// count. Writers keep the set: the relay never writes.
//
// # The writer rule
//
// A writer changes the key and its member in one step, with the score from the clock of the server:
//
//	-- KEYS[1] flag key, KEYS[2] set key (prefix .. ":updated"), ARGV[1] value ("" deletes), ARGV[2] member (the key)
//	if ARGV[1] == "" then
//	  redis.call("DEL", KEYS[1]); redis.call("ZREM", KEYS[2], ARGV[2])
//	else
//	  local t = redis.call("TIME")
//	  redis.call("SET", KEYS[1], ARGV[1])
//	  redis.call("ZADD", KEYS[2], t[1] * 1000 + math.floor(t[2] / 1000), ARGV[2])
//	end
//	return 1
//
// A prefix without the set is read in full at every pass, as before: the set is the opt-in.
package keysync

import (
	"bytes"
	"encoding/json/jsontext"
	"fmt"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
)

// SetSuffix follows the prefix in the key of the sorted set.
const SetSuffix = ":updated"

// SetKey is the key of the sorted set of the flag keys under a prefix.
func SetKey(prefix string) string { return prefix + SetSuffix }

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
}

// Present tells whether the set exists: an absent set (and one that was emptied) is no opt-in.
func (s Snapshot) Present() bool { return s.Count > 0 }

// Scores are the update times by flag name (the key less the prefix) of the members under the prefix.
func (s Snapshot) Scores(prefix string) map[string]int64 {
	out := make(map[string]int64, len(s.Members))

	for _, member := range s.Members {
		name, ok := strings.CutPrefix(member.Key, prefix)
		if ok {
			out[name] = member.Score
		}
	}

	return out
}

// Wanted are the members whose key a delta must read: one the set does not hold, or whose score differs from the held
// one, or that is newer than the overlap before the time of the server (a rewrite at one score is seen while it is
// recent). The members outside the prefix are no flags. held gives the update time held for a flag name.
func (s Snapshot) Wanted(prefix string, overlap time.Duration, held func(name string) (int64, bool)) []Member {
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

// Read is the read a [deltaset.Set] takes: the items, the count of the set and the time of the server.
func (s Snapshot) Read(items []deltaset.Item, hasCount bool) deltaset.Read {
	return deltaset.Read{
		Items: items, Count: s.Count, HasCount: hasCount, StoreNow: s.StoreNow, HasStoreNow: s.StoreNow > 0,
	}
}

// Definition is the definition of an item from a value: the value compacted. A value that is no JSON is
// [storekit.ErrFlagNotJSON], so that the pass fails before the set applies it.
func Definition(value []byte) (jsontext.Value, error) {
	def := jsontext.Value(bytes.Clone(value))

	err := def.Compact(jsontext.AllowDuplicateNames(true), jsontext.AllowInvalidUTF8(true))
	if err != nil {
		return nil, storekit.ErrFlagNotJSON
	}

	return def, nil
}

// Document is the flag file of the live items, sorted as [deltaset.Set.Live] gives them. A document over limit bytes is
// the error of [storekit.FlagDocument.Add].
func Document(live []deltaset.Item, limit int64) ([]byte, error) {
	doc := storekit.NewFlagDocument("", limit)

	for _, item := range live {
		err := doc.Add(item.Key, item.Definition)
		if err != nil {
			return nil, fmt.Errorf("flag file: %w", err)
		}
	}

	return doc.Bytes(), nil
}
