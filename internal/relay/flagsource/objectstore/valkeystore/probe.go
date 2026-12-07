package valkeystore

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
)

// allScores asks [Store.probe] for every member of the set.
const allScores = -1

// msPerSecond and usPerMilli turn the answer of TIME into milliseconds.
const (
	msPerSecond = 1000
	usPerMilli  = 1000
)

// probeReplies is the number of answers of one probe: the cardinality, the members and the time.
const probeReplies = 3

// errProbeRefused is the cause of a probe that the server refused (the ACL of the user lacks one of its commands): the
// file is then read in full at every pass, as before the sorted set.
var errProbeRefused = errors.New("valkey: the sorted set cannot be read")

// probe is the atomic read of the sorted set of a prefix: one MULTI with ZCARD, ZRANGEBYSCORE from since (every member
// for [allScores]) and TIME, then EXEC, so that no write lands between the count and the members. On a cluster all of
// it is one key, so one slot. A refused command is [errProbeRefused].
func (s *Store) probe(ctx context.Context, prefix string, since int64) (keysync.Snapshot, error) {
	client, err := s.conn(ctx)
	if err != nil {
		return keysync.Snapshot{}, err
	}

	low := "-inf"
	if since != allScores {
		low = strconv.FormatInt(since, 10)
	}

	set, build := keysync.SetKey(prefix), client.B()
	results := client.DoMulti(ctx,
		build.Multi().Build(),
		build.Zcard().Key(set).Build(),
		build.Zrangebyscore().Key(set).Min(low).Max("+inf").Withscores().Build(),
		build.Time().Build(),
		build.Exec().Build(),
	)

	for _, res := range results {
		resErr := res.Error()
		if resErr == nil {
			continue
		}

		reply, replied := replyOf(resErr)
		if replied && refused(reply.Error()) {
			return keysync.Snapshot{}, fmt.Errorf("%w", errProbeRefused)
		}

		return keysync.Snapshot{}, classify(ctx, resErr)
	}

	snap, err := snapshotOf(results[len(results)-1])
	if err != nil {
		return keysync.Snapshot{}, classify(ctx, err)
	}

	return snap, nil
}

// snapshotOf reads the answer of EXEC of a probe.
func snapshotOf(exec valkey.ValkeyResult) (keysync.Snapshot, error) {
	replies, err := exec.ToArray()
	if err != nil || len(replies) != probeReplies {
		return keysync.Snapshot{}, errors.Join(errBadProbe, err)
	}

	count, err := replies[0].AsInt64()
	if err != nil {
		return keysync.Snapshot{}, errors.Join(errBadProbe, err)
	}

	scored, err := replies[1].AsZScores()
	if err != nil {
		return keysync.Snapshot{}, errors.Join(errBadProbe, err)
	}

	clock, err := replies[2].AsIntSlice()
	if err != nil || len(clock) != 2 {
		return keysync.Snapshot{}, errors.Join(errBadProbe, err)
	}

	snap := keysync.Snapshot{Count: int(count), StoreNow: clock[0]*msPerSecond + clock[1]/usPerMilli}

	for _, one := range scored {
		snap.Members = append(snap.Members, keysync.Member{Key: one.Member, Score: int64(one.Score)})
	}

	return snap, nil
}

// errBadProbe is the cause of an answer of EXEC that is not the three answers of a probe.
var errBadProbe = errors.New("valkey: the answer of the sorted set read is not understood")
