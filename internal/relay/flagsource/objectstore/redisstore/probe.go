package redisstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
)

// probe is the atomic read of the sorted set of a prefix: one MULTI with ZCARD, ZRANGEBYSCORE from since (every member
// for [keysync.AllScores]) and TIME, then EXEC, so that no write lands between the count and the members. On a cluster
// the one key is one slot (TIME has no key). A refused command is [keysync.ErrRefused]; a key of the set that holds
// another kind of value is [keysync.ErrWrongType].
func (s *Store) probe(ctx context.Context, prefix string, since int64) (keysync.Snapshot, error) {
	low := "-inf"
	if since != keysync.AllScores {
		low = strconv.FormatInt(since, 10)
	}

	set := keysync.SetKey(prefix)
	pipe := s.client.TxPipeline()
	count := pipe.ZCard(ctx, set)
	members := pipe.ZRangeByScoreWithScores(ctx, set, &redis.ZRangeBy{Min: low, Max: "+inf"})
	clock := pipe.Time(ctx)

	_, execErr := pipe.Exec(ctx)
	if execErr != nil {
		for _, err := range []error{execErr, count.Err(), members.Err(), clock.Err()} {
			reply, replied := errors.AsType[redis.Error](err)
			if replied && refused(reply.Error()) {
				return keysync.Snapshot{}, fmt.Errorf("%w", keysync.ErrRefused)
			}

			if replied && isWrongType(err) {
				return keysync.Snapshot{}, fmt.Errorf("%w", keysync.ErrWrongType)
			}
		}

		return keysync.Snapshot{}, classify(ctx, execErr)
	}

	scored, err := members.Result()
	if err != nil {
		return keysync.Snapshot{}, classify(ctx, err)
	}

	snap := keysync.Snapshot{Count: int(count.Val()), StoreNow: clock.Val().UnixMilli()}

	for _, one := range scored {
		name, isString := one.Member.(string)
		if !isString {
			return keysync.Snapshot{}, classify(ctx, errBadProbe)
		}

		snap.Members = append(snap.Members, keysync.Member{Key: name, Score: int64(one.Score)})
	}

	return snap, nil
}

// errBadProbe is the cause of an answer of the sorted set read that is not understood.
var errBadProbe = errors.New("redis: the answer of the sorted set read is not understood")
