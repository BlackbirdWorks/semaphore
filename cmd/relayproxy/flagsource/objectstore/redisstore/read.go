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

// notString marks the length of a key that holds no string.
const notString = -1

// values reads the string values of keys, in order, and hands each one that exists to visit. A key that is gone, or
// that holds no string, is left out. The length of every value is asked first (STRLEN, one pipeline for a batch of
// keys) and a value of more than limit bytes is [objectstore.ErrTooLarge] before any byte of it is transferred. The
// values are then read (GET, one pipeline for a batch), in batches whose values together are about limit bytes, so the
// memory that one read holds is bounded by the limit. On a cluster the pipeline goes to the node of each key.
func (s *Store) values(
	ctx context.Context, keys []string, limit int64, visit func(key string, value []byte) error,
) error {
	limit = max(limit, 0)

	for start := 0; start < len(keys); start += batchSize {
		batch := keys[start:min(start+batchSize, len(keys))]

		lengths, err := s.lengths(ctx, batch)
		if err != nil {
			return err
		}

		from, held := 0, int64(0)

		for i, size := range lengths {
			if size > limit {
				return objectstore.ErrTooLarge
			}

			if size > 0 && held+size > limit && i > from {
				err = s.fetch(ctx, batch[from:i], visit)
				if err != nil {
					return err
				}

				from, held = i, 0
			}

			held += max(size, 0)
		}

		err = s.fetch(ctx, batch[from:], visit)
		if err != nil {
			return err
		}
	}

	return nil
}

// lengths is the STRLEN of each key in one pipeline; [notString] for a key that holds no string.
func (s *Store) lengths(ctx context.Context, keys []string) ([]int64, error) {
	pipe := s.client.Pipeline()
	cmds := make([]*redis.IntCmd, len(keys))

	for i, key := range keys {
		cmds[i] = pipe.StrLen(ctx, key)
	}

	_, execErr := pipe.Exec(ctx)

	failed := execErr != nil && pipelineLevel(execErr, intCmds(cmds))
	if failed {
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

// fetch is the GET of each key in one pipeline, and the values that exist go to visit in the order of the keys. A key
// whose STRLEN was zero may be gone or empty: only the GET tells.
func (s *Store) fetch(ctx context.Context, keys []string, visit func(key string, value []byte) error) error {
	if len(keys) == 0 {
		return nil
	}

	type pending struct {
		cmd *redis.StringCmd
		key string
	}

	pipe := s.client.Pipeline()
	asked := make([]pending, 0, len(keys))

	for _, key := range keys {
		asked = append(asked, pending{key: key, cmd: pipe.Get(ctx, key)})
	}

	_, execErr := pipe.Exec(ctx)

	if execErr != nil && pipelineLevel(execErr, stringCmds(asked, func(p pending) redis.Cmder { return p.cmd })) {
		return classify(ctx, execErr)
	}

	for _, item := range asked {
		value, err := item.cmd.Bytes()

		switch {
		case err == nil:
			visitErr := visit(item.key, value)
			if visitErr != nil {
				return visitErr
			}
		case errors.Is(err, redis.Nil), isWrongType(err):
			continue
		default:
			return classify(ctx, err)
		}
	}

	return nil
}

// pipelineLevel reports whether an error of Exec belongs to the pipeline and to none of its commands: a login that was
// refused or a connection that could not be made leaves the commands with no error of their own.
func pipelineLevel(err error, cmds []redis.Cmder) bool {
	if err == nil {
		return false
	}

	return !slices.ContainsFunc(cmds, func(cmd redis.Cmder) bool { return cmd.Err() != nil })
}

func intCmds(cmds []*redis.IntCmd) []redis.Cmder {
	out := make([]redis.Cmder, len(cmds))
	for i, cmd := range cmds {
		out[i] = cmd
	}

	return out
}

// stringCmds is the commands of the items, as the interface that pipelineLevel reads.
func stringCmds[T any](items []T, cmd func(T) redis.Cmder) []redis.Cmder {
	out := make([]redis.Cmder, len(items))
	for i, item := range items {
		out[i] = cmd(item)
	}

	return out
}
