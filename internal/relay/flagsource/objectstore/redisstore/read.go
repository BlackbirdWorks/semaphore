package redisstore

import (
	"context"
	"errors"
	"slices"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
)

// batchSize is the most keys that one pipeline asks for.
const batchSize = 1000

// notString marks the planned length of a key that holds no string.
const notString = -1

// values reads the string values of keys, in order, and hands each one that exists to visit. A key that is gone, or
// that holds no string, is left out. For each batch of keys (at most 1000, one pipeline each) the lengths are asked
// first (STRLEN) and added to a running total: when the total passes limit the read is [objectstore.ErrTooLarge], and
// no value of that batch is read. The values are then read with GETRANGE key 0 <planned length>, so the server sends at
// most one byte more than planned for a key, whatever happens to the value in between: one that is longer is
// [ErrChanged], to be read again at the next poll. The bytes received by a read are therefore at most limit plus one
// byte for each key, and one batch holds no more. On a cluster the pipeline goes to the node of each key.
func (s *Store) values(
	ctx context.Context, keys []string, limit int64, visit func(key string, value []byte) error,
) error {
	limit = max(limit, 0)
	total := int64(0)

	for start := 0; start < len(keys); start += batchSize {
		batch := keys[start:min(start+batchSize, len(keys))]

		var (
			taken int64
			err   error
		)

		// a value that grew between its length and its read: ask for the lengths again, as the connection allows (each
		// attempt receives at most the limit plus one byte for each key)
		err = storekit.Reread(ctx, s.retries, s.backoff, func(err error) bool { return errors.Is(err, ErrChanged) },
			func() error {
				var readErr error

				taken, readErr = s.readBatch(ctx, batch, limit-total, visit)

				return readErr
			})
		if err != nil {
			if ctx.Err() != nil && errors.Is(err, context.Cause(ctx)) {
				return classify(ctx, err) // the pause between two attempts ended with the context
			}

			return exhausted(err)
		}

		total += taken
	}

	return nil
}

// readBatch is the lengths of a batch, and then its values when the lengths fit in room bytes; it returns the bytes
// that the values took, which are charged to the next batch.
func (s *Store) readBatch(
	ctx context.Context, batch []string, room int64, visit func(key string, value []byte) error,
) (int64, error) {
	sizes, err := s.lengths(ctx, batch)
	if err != nil {
		return 0, err
	}

	planned := int64(0)
	for _, size := range sizes {
		planned += max(size, 0)
	}

	if planned > room {
		return 0, objectstore.ErrTooLarge
	}

	// a value may be longer than planned by its share of the room that the lengths left: the bytes of a read stay
	// within the limit, and a value that changed a little is read whole
	share := (room - planned) / max(int64(len(sizes)-countOf(sizes, notString)), 1)

	return s.fetch(ctx, batch, sizes, func(size int64) int64 { return size + share }, visit)
}

// lengths is the STRLEN of each key in one pipeline; [notString] for a key that holds no string.
func (s *Store) lengths(ctx context.Context, keys []string) ([]int64, error) {
	pipe := s.client.Pipeline()
	cmds := make([]*redis.IntCmd, len(keys))

	for i, key := range keys {
		cmds[i] = pipe.StrLen(ctx, key)
	}

	_, execErr := pipe.Exec(ctx)

	generic := make([]redis.Cmder, len(cmds))
	for i, cmd := range cmds {
		generic[i] = cmd
	}

	if execErr != nil && pipelineLevel(execErr, generic) {
		return nil, classify(ctx, execErr)
	}

	sizes := make([]int64, len(keys))

	for i, cmd := range cmds {
		size, err := cmd.Result()

		switch {
		case err == nil:
			sizes[i] = size
		case isWrongType(err):
			sizes[i] = notString
		default:
			return nil, classify(ctx, err)
		}
	}

	return sizes, nil
}

// countOf is how many of the sizes are n.
func countOf(sizes []int64, n int64) int {
	return len(sizes) - len(slices.DeleteFunc(slices.Clone(sizes), func(size int64) bool { return size == n }))
}

// pending is a key, its planned length and the command that reads it.
type pending struct {
	cmd  *redis.StringCmd
	key  string
	size int64
}

// answer is what a key gave: its value, or nothing when it is gone or holds no string.
type answer struct {
	key   string
	value []byte
	end   int64 // the last byte that was asked for
	ok    bool
}

// fetch is the GETRANGE of each key that holds a string (up to the byte that endOf gives for its length), in one pipeline; the values that exist go to visit in the
// order of the keys, after every answer was checked. An empty reply is a key that is gone or a value that is empty:
// one more pipeline (EXISTS, then GETRANGE again) tells which.
func (s *Store) fetch(
	ctx context.Context, keys []string, sizes []int64, endOf func(size int64) int64,
	visit func(key string, value []byte) error,
) (int64, error) {
	if len(sizes) == countOf(sizes, notString) {
		return 0, nil
	}

	pipe := s.client.Pipeline()
	asked := make([]pending, 0, len(keys))

	for i, key := range keys {
		if sizes[i] != notString {
			asked = append(
				asked,
				pending{key: key, size: endOf(sizes[i]), cmd: pipe.GetRange(ctx, key, 0, endOf(sizes[i]))},
			)
		}
	}

	_, execErr := pipe.Exec(ctx)

	if execErr != nil && pipelineLevel(execErr, cmdsOf(asked)) {
		return 0, classify(ctx, execErr)
	}

	answers, err := collect(ctx, asked)
	if err != nil {
		return 0, err
	}

	err = s.checkEmpty(ctx, answers)
	if err != nil {
		return 0, err
	}

	taken := int64(0)

	for _, one := range answers {
		if !one.ok {
			continue
		}

		visitErr := visit(one.key, one.value)
		if visitErr != nil {
			return 0, visitErr
		}

		taken += int64(len(one.value))
	}

	return taken, nil
}

// collect is the answers of the pipeline. A reply longer than its limit is a value that grew: the batch is read again,
// with new lengths.
func collect(ctx context.Context, asked []pending) ([]answer, error) {
	answers := make([]answer, 0, len(asked))

	for _, item := range asked {
		value, err := item.cmd.Bytes()

		switch {
		case err == nil && int64(len(value)) > item.size:
			return nil, errChanged() // nothing was handed to visit: the batch is read again
		case err == nil:
			answers = append(answers, answer{key: item.key, value: value, end: item.size, ok: true})
		case errors.Is(err, redis.Nil), isWrongType(err):
			answers = append(answers, answer{key: item.key}) // gone, or no string
		default:
			return nil, classify(ctx, err)
		}
	}

	return answers, nil
}

// checkEmpty tells, for the answers with an empty value, whether the key is there (an empty value) or gone: one
// pipeline for all of them, and none when no answer is empty. The pipeline asks EXISTS first and then the GETRANGE
// again, because a key that was gone at the first GETRANGE can be written before the EXISTS runs: its EXISTS is then 1,
// and without the second read the value would be served as empty. A second read that is not empty is a value that was
// written while the batch was read: [ErrChanged], the batch is read again (a key that is gone again, or that holds no
// string, is gone).
//
// One case stays: a key that is absent at the first GETRANGE, then gets a non-empty SET before the EXISTS, and a DEL
// before the second GETRANGE, is returned as an empty value that never existed. It needs two writes inside one round
// trip, and the caller treats empty bytes as the transient problem "the object is empty": it keeps the flags it
// serves and the next poll corrects it (TestSource_Poll_AProblemStaysInItsFlagSet, row "a flag file is empty"). It is
// accepted because the only atomic forms are MULTI and EVAL_RO, which a +@read ACL user usually lacks.
func (s *Store) checkEmpty(ctx context.Context, answers []answer) error {
	pipe := s.client.Pipeline()

	var (
		index  []int
		checks []*redis.IntCmd
		reads  []*redis.StringCmd
	)

	for i, one := range answers {
		if one.ok && len(one.value) == 0 {
			index = append(index, i)
			checks = append(checks, pipe.Exists(ctx, one.key))
			reads = append(reads, pipe.GetRange(ctx, one.key, 0, one.end))
		}
	}

	if len(checks) == 0 {
		return nil
	}

	_, execErr := pipe.Exec(ctx)

	cmds := make([]redis.Cmder, 0, len(checks)+len(reads))
	for i := range checks {
		cmds = append(cmds, checks[i], reads[i])
	}

	if execErr != nil && pipelineLevel(execErr, cmds) {
		return classify(ctx, execErr)
	}

	for i, check := range checks {
		count, err := check.Result()
		if err != nil {
			return classify(ctx, err)
		}

		present, err := stillEmpty(ctx, count, reads[i])
		if err != nil {
			return err
		}

		answers[index[i]].ok = present
	}

	return nil
}

// stillEmpty tells whether a key with an empty answer is there, from its EXISTS and its second read: a second read that
// is not empty is [ErrChanged]; a key that is gone again, or that holds no string, is gone.
func stillEmpty(ctx context.Context, exists int64, again *redis.StringCmd) (bool, error) {
	value, err := again.Bytes()

	switch {
	case err == nil && len(value) > 0:
		return false, errChanged()
	case err == nil, errors.Is(err, redis.Nil):
		return exists > 0, nil
	case isWrongType(err):
		return false, nil
	}

	return false, classify(ctx, err)
}

// errChanged is the failure of a value that grew between the question of its length and its read.
func errChanged() error {
	return &objectstore.FetchError{Err: ErrChanged, Reason: objectstore.ReasonError, Retryable: true}
}

// cmdsOf is the commands of the pending reads, as the interface that pipelineLevel reads.
func cmdsOf(items []pending) []redis.Cmder {
	out := make([]redis.Cmder, len(items))
	for i, item := range items {
		out[i] = item.cmd
	}

	return out
}

// pipelineLevel reports whether an error of Exec belongs to the pipeline and to none of its commands: a login that was
// refused or a connection that could not be made leaves the commands with no error of their own.
func pipelineLevel(err error, cmds []redis.Cmder) bool {
	if err == nil {
		return false
	}

	return !slices.ContainsFunc(cmds, func(cmd redis.Cmder) bool { return cmd.Err() != nil })
}
