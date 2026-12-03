package redisstore

import (
	"context"
	"errors"
	"slices"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
)

// batchSize is the most keys that one pipeline asks for.
const batchSize = 1000

// values reads the string values of keys, in order, and hands each one that exists to visit. A key that is gone, or
// that holds no string, is left out. Each value is read with GETRANGE key 0 limit, one pipeline for a batch of keys:
// the server sends at most limit+1 bytes of a value whatever its size (even when it grows between two commands), and
// a reply longer than limit is [objectstore.ErrTooLarge]. On a cluster the pipeline goes to the node of each key.
func (s *Store) values(
	ctx context.Context, keys []string, limit int64, visit func(key string, value []byte) error,
) error {
	limit = max(limit, 0)

	for start := 0; start < len(keys); start += batchSize {
		err := s.fetch(ctx, keys[start:min(start+batchSize, len(keys))], limit, visit)
		if err != nil {
			return err
		}
	}

	return nil
}

// pending is a key and the command that reads it.
type pending struct {
	cmd *redis.StringCmd
	key string
}

// fetch is the GETRANGE of each key in one pipeline; the values that exist go to visit in the order of the keys. An
// empty reply is a key that is gone or a value that is empty: one more pipeline (EXISTS) tells which.
func (s *Store) fetch(
	ctx context.Context, keys []string, limit int64, visit func(key string, value []byte) error,
) error {
	pipe := s.client.Pipeline()
	asked := make([]pending, 0, len(keys))

	for _, key := range keys {
		asked = append(asked, pending{key: key, cmd: pipe.GetRange(ctx, key, 0, limit)})
	}

	_, execErr := pipe.Exec(ctx)

	if execErr != nil && pipelineLevel(execErr, cmdsOf(asked)) {
		return classify(ctx, execErr)
	}

	var empty []string

	for _, item := range asked {
		value, err := item.cmd.Bytes()

		switch {
		case err == nil && int64(len(value)) > limit:
			return objectstore.ErrTooLarge
		case err == nil && len(value) == 0:
			empty = append(empty, item.key)
		case err == nil:
			visitErr := visit(item.key, value)
			if visitErr != nil {
				return visitErr
			}
		case errors.Is(err, redis.Nil), isWrongType(err):
			continue // gone, or no string
		default:
			return classify(ctx, err)
		}
	}

	return s.visitEmpty(ctx, keys, empty, visit)
}

// visitEmpty hands the keys with an empty value to visit, in the order of keys: a key that is gone is left out.
func (s *Store) visitEmpty(
	ctx context.Context, keys, empty []string, visit func(key string, value []byte) error,
) error {
	if len(empty) == 0 {
		return nil
	}

	pipe := s.client.Pipeline()
	checks := make([]*redis.IntCmd, len(empty))

	for i, key := range empty {
		checks[i] = pipe.Exists(ctx, key)
	}

	_, execErr := pipe.Exec(ctx)

	cmds := make([]redis.Cmder, len(checks))
	for i, check := range checks {
		cmds[i] = check
	}

	if execErr != nil && pipelineLevel(execErr, cmds) {
		return classify(ctx, execErr)
	}

	present := make(map[string]bool, len(empty))

	for i, check := range checks {
		count, err := check.Result()
		if err != nil {
			return classify(ctx, err)
		}

		present[empty[i]] = count > 0
	}

	for _, key := range keys {
		if present[key] {
			visitErr := visit(key, []byte{})
			if visitErr != nil {
				return visitErr
			}
		}
	}

	return nil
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
