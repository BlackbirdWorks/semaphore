package redisstore

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
)

// probe is the atomic read of the sorted set of a prefix: one MULTI with ZCARD, ZRANGEBYSCORE from since (every member
// for [keysync.AllScores]), TIME and ROLE, then EXEC, so that no write lands between the count and the members. On a
// cluster the one key is one slot (TIME and ROLE have no key). A refused command is [keysync.ErrRefused]; a key of the
// set that holds another kind of value is [keysync.ErrWrongType].
//
// ROLE is in the same transaction, so that the role of the node that answered costs no round trip. A server whose ACL
// refuses ROLE gets a probe without it from then on (one more round trip, once): its reads are then [deltaset.MayLag].
func (s *Store) probe(ctx context.Context, prefix string, since int64) (keysync.Snapshot, error) {
	snap, err := s.probeWith(ctx, prefix, since, !s.noRole.Load())
	if errors.Is(err, errRoleRefused) {
		s.noRole.Store(true)

		return s.probeWith(ctx, prefix, since, false)
	}

	return snap, err
}

func (s *Store) probeWith(ctx context.Context, prefix string, since int64, withRole bool) (keysync.Snapshot, error) {
	low := "-inf"
	if since != keysync.AllScores {
		low = strconv.FormatInt(since, 10)
	}

	set := keysync.SetKey(prefix)
	pipe := s.client.TxPipeline()
	count := pipe.ZCard(ctx, set)
	members := pipe.ZRangeByScoreWithScores(ctx, set, &redis.ZRangeBy{Min: low, Max: "+inf"})
	clock := pipe.Time(ctx)

	var role *redis.Cmd
	if withRole {
		role = pipe.Do(ctx, "ROLE")
	}

	_, execErr := pipe.Exec(ctx)
	if execErr != nil {
		cmds := []redis.Cmder{count, members, clock}
		if withRole {
			cmds = append(cmds, role)
		}

		return keysync.Snapshot{}, failureOf(ctx, execErr, cmds, withRole)
	}

	scored, err := members.Result()
	if err != nil {
		return keysync.Snapshot{}, classify(ctx, err)
	}

	snap := keysync.Snapshot{
		Count:    int(count.Val()),
		StoreNow: clock.Val().UnixMilli(),
		Primary:  withRole && isPrimary(role),
	}

	for _, one := range scored {
		name, isString := one.Member.(string)
		if !isString {
			return keysync.Snapshot{}, classify(ctx, errBadProbe)
		}

		snap.Members = append(snap.Members, keysync.Member{Key: name, Score: int64(one.Score)})
	}

	return snap, nil
}

// failureOf is the error of a transaction that failed: a refusal or a wrong type that the exec or one of its commands
// reports, or the classified error of the exec.
func failureOf(ctx context.Context, execErr error, cmds []redis.Cmder, withRole bool) error {
	errs := make([]error, 0, 1+len(cmds))
	errs = append(errs, execErr)

	for _, cmd := range cmds {
		errs = append(errs, cmd.Err())
	}

	for _, err := range errs {
		reply, replied := errors.AsType[redis.Error](err)
		if replied && (refused(reply.Error()) || unknownRole(reply.Error(), withRole)) {
			return refusal(reply.Error(), withRole)
		}

		if replied && isWrongType(err) {
			return fmt.Errorf("%w", keysync.ErrWrongType)
		}
	}

	return classify(ctx, execErr)
}

// errRoleRefused is the refusal of ROLE by the ACL of the user.
var errRoleRefused = errors.New("redis: ROLE is refused")

// refusal is the error of a command the server refused: that of ROLE when the probe asked for it and the text names it.
func refusal(text string, withRole bool) error {
	if withRole && strings.Contains(strings.ToLower(text), "'role'") {
		return fmt.Errorf("%w", errRoleRefused)
	}

	return fmt.Errorf("%w", keysync.ErrRefused)
}

// unknownRole tells whether the server does not know ROLE (a renamed or disabled command: the transaction is discarded
// when the command is queued). It is treated like a refusal of ROLE: the probe is sent without it.
func unknownRole(text string, withRole bool) bool {
	lower := strings.ToLower(text)

	return withRole && strings.Contains(lower, "unknown command") && strings.Contains(lower, "'role'")
}

// isPrimary tells whether the answer of ROLE, which came in the same transaction as the read, is that of a primary. An
// answer that is not understood is no primary: the read may lag.
func isPrimary(role *redis.Cmd) bool {
	parts, err := role.Slice()
	if err != nil || len(parts) == 0 {
		return false
	}

	name, isString := parts[0].(string)

	return isString && name == "master"
}

// errBadProbe is the cause of an answer of the sorted set read that is not understood.
var errBadProbe = errors.New("redis: the answer of the sorted set read is not understood")
