package valkeystore

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
	"github.com/blackbirdworks/semaphore/pkgs/valkeyerr"
)

// msPerSecond and usPerMilli turn the answer of TIME into milliseconds.
const (
	msPerSecond = 1000
	usPerMilli  = 1000
)

// probeReplies is the number of answers of one probe: the cardinality, the members, the time and the role.
const probeReplies = 4

// rolePrimary is the first element of the answer of ROLE of a primary.
const rolePrimary = "master"

// errRoleRefused is the refusal of ROLE by the ACL of the user.
var errRoleRefused = errors.New("valkey: ROLE is refused")

// errBadProbe is the cause of an answer of EXEC that is not the three answers of a probe.
var errBadProbe = errors.New("valkey: the answer of the sorted set read is not understood")

// probe is the atomic read of the sorted set of a prefix: one MULTI with ZCARD, ZRANGEBYSCORE from since (every member
// for [keysync.AllScores]), TIME and ROLE, then EXEC, so that no write lands between the count and the members. On a
// cluster all of it is one key, so one slot. A refused command is [keysync.ErrRefused]; a key of the set that holds
// another kind of value is [keysync.ErrWrongType]. A command refused when it runs, inside the answer of EXEC, is a
// refusal as one refused when it is queued.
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
	client, err := s.conn(ctx)
	if err != nil {
		return keysync.Snapshot{}, err
	}

	low := "-inf"
	if since != keysync.AllScores {
		low = strconv.FormatInt(since, 10)
	}

	set, build := keysync.SetKey(prefix), client.B()
	cmds := valkey.Commands{
		build.Multi().Build(),
		build.Zcard().Key(set).Build(),
		build.Zrangebyscore().Key(set).Min(low).Max("+inf").Withscores().Build(),
		build.Time().Build(),
	}

	if withRole {
		cmds = append(cmds, build.Role().Build())
	}

	results := client.DoMulti(ctx, append(cmds, build.Exec().Build())...)

	for _, res := range results {
		resErr := res.Error()
		if resErr == nil {
			continue
		}

		reply, replied := valkeyerr.Reply(resErr)
		if replied && (refused(reply.Error()) || unknownRole(reply.Error(), withRole)) {
			return keysync.Snapshot{}, refusal(reply.Error(), withRole)
		}

		return keysync.Snapshot{}, classify(ctx, resErr)
	}

	snap, err := snapshotOf(results[len(results)-1], withRole)
	if errors.Is(err, keysync.ErrWrongType) || errors.Is(err, keysync.ErrRefused) || errors.Is(err, errRoleRefused) {
		return keysync.Snapshot{}, err
	}

	if err != nil {
		return keysync.Snapshot{}, classify(ctx, err)
	}

	return snap, nil
}

// snapshotOf reads the answer of EXEC of a probe.
func snapshotOf(exec valkey.ValkeyResult, withRole bool) (keysync.Snapshot, error) {
	want := probeReplies
	if !withRole {
		want--
	}

	replies, err := exec.ToArray()
	if err != nil || len(replies) != want {
		return keysync.Snapshot{}, errors.Join(errBadProbe, err)
	}

	err = nestedFailure(replies, withRole)
	if err != nil {
		return keysync.Snapshot{}, err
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

	snap := keysync.Snapshot{
		Count: int(
			count,
		),
		StoreNow: clock[0]*msPerSecond + clock[1]/usPerMilli,
		Primary:  withRole && isPrimary(replies[3]),
	}

	for _, one := range scored {
		snap.Members = append(snap.Members, keysync.Member{Key: one.Member, Score: int64(one.Score)})
	}

	return snap, nil
}

// refusal is the error of a command the server refused: that of ROLE when the probe asked for it and the text names it.
func refusal(text string, withRole bool) error {
	if withRole && strings.Contains(strings.ToLower(text), "'role'") {
		return errRoleRefused
	}

	return keysync.ErrRefused
}

// unknownRole tells whether the server does not know ROLE (a renamed or disabled command: the transaction is discarded
// when the command is queued). It is treated like a refusal of ROLE: the probe is sent without it.
func unknownRole(text string, withRole bool) bool {
	lower := strings.ToLower(text)

	return withRole && strings.Contains(lower, "unknown command") && strings.Contains(lower, "'role'")
}

// nestedFailure is the refusal or the wrong type that a command reports inside the answer of EXEC, nil when none does.
func nestedFailure(replies []valkey.ValkeyMessage, withRole bool) error {
	for _, reply := range replies {
		nested, replied := valkeyerr.Reply(reply.Error())
		if replied && (refused(nested.Error()) || unknownRole(nested.Error(), withRole)) {
			return refusal(nested.Error(), withRole)
		}

		if isWrongType(reply.Error()) {
			return keysync.ErrWrongType
		}
	}

	return nil
}

// isPrimary tells whether the answer of ROLE, which came in the same transaction as the read, is that of a primary. An
// answer that is not understood is no primary: the read may lag.
func isPrimary(role valkey.ValkeyMessage) bool {
	parts, err := role.ToArray()
	if err != nil || len(parts) == 0 {
		return false
	}

	name, err := parts[0].ToString()

	return err == nil && name == rolePrimary
}
