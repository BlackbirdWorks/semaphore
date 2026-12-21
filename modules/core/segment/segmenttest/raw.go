package segmenttest

import (
	"context"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/pkgs/valkeyerr"
)

// multiExecFrame is the MULTI and the EXEC around the commands of a transaction.
const multiExecFrame = 2

// ValkeyRaw is a [Raw] over a valkey-go client.
type ValkeyRaw struct{ client valkey.Client }

// RedisRaw is a [Raw] over a go-redis client.
type RedisRaw struct{ client redis.UniversalClient }

// NewValkeyRaw returns a [ValkeyRaw] over the client.
func NewValkeyRaw(client valkey.Client) *ValkeyRaw { return &ValkeyRaw{client: client} }

// NewRedisRaw returns a [RedisRaw] over the client.
func NewRedisRaw(client redis.UniversalClient) *RedisRaw { return &RedisRaw{client: client} }

// HSet sets a field of a hash.
func (r *ValkeyRaw) HSet(ctx context.Context, key, field, value string) error {
	return wrapRaw(r.client.Do(ctx, r.client.B().Hset().Key(key).FieldValue().FieldValue(field, value).Build()).Error())
}

// Set sets a string key.
func (r *ValkeyRaw) Set(ctx context.Context, key, value string) error {
	return wrapRaw(r.client.Do(ctx, r.client.B().Set().Key(key).Value(value).Build()).Error())
}

// Get reads a string key.
func (r *ValkeyRaw) Get(ctx context.Context, key string) (string, bool, error) {
	value, err := r.client.Do(ctx, r.client.B().Get().Key(key).Build()).ToString()
	if valkeyerr.IsNil(err) {
		return "", false, nil
	}

	return value, err == nil, wrapRaw(err)
}

// Del removes a key.
func (r *ValkeyRaw) Del(ctx context.Context, key string) error {
	return wrapRaw(r.client.Do(ctx, r.client.B().Del().Key(key).Build()).Error())
}

// HSet sets a field of a hash.
func (r *RedisRaw) HSet(ctx context.Context, key, field, value string) error {
	return wrapRaw(r.client.HSet(ctx, key, field, value).Err())
}

// Set sets a string key.
func (r *RedisRaw) Set(ctx context.Context, key, value string) error {
	return wrapRaw(r.client.Set(ctx, key, value, 0).Err())
}

// Get reads a string key.
func (r *RedisRaw) Get(ctx context.Context, key string) (string, bool, error) {
	value, err := r.client.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}

	return value, err == nil, wrapRaw(err)
}

// Del removes a key.
func (r *RedisRaw) Del(ctx context.Context, key string) error {
	return wrapRaw(r.client.Del(ctx, key).Err())
}

// PTTL reads the remaining life of a key in milliseconds: -2 for a key that does not exist, -1 for one without expiry.
func (r *ValkeyRaw) PTTL(ctx context.Context, key string) (int64, error) {
	millis, err := r.client.Do(ctx, r.client.B().Pttl().Key(key).Build()).AsInt64()

	return millis, wrapRaw(err)
}

// PTTL reads the remaining life of a key in milliseconds: -2 for a key that does not exist, -1 for one without expiry.
func (r *RedisRaw) PTTL(ctx context.Context, key string) (int64, error) {
	reply, err := r.client.Do(ctx, "PTTL", key).Int64()

	return reply, wrapRaw(err)
}

// PTTLs reads the remaining life of several keys inside one MULTI/EXEC.
func (r *ValkeyRaw) PTTLs(ctx context.Context, keys ...string) ([]int64, error) {
	cmds := make(valkey.Commands, 0, len(keys)+multiExecFrame)
	cmds = append(cmds, r.client.B().Multi().Build())

	for _, key := range keys {
		cmds = append(cmds, r.client.B().Pttl().Key(key).Build())
	}

	cmds = append(cmds, r.client.B().Exec().Build())

	replies := r.client.DoMulti(ctx, cmds...)

	answers, err := replies[len(replies)-1].ToArray()
	if err != nil {
		return nil, wrapRaw(err)
	}

	out := make([]int64, len(answers))

	for i, answer := range answers {
		out[i], err = answer.AsInt64()
		if err != nil {
			return nil, wrapRaw(err)
		}
	}

	return out, nil
}

// PTTLs reads the remaining life of several keys inside one MULTI/EXEC.
func (r *RedisRaw) PTTLs(ctx context.Context, keys ...string) ([]int64, error) {
	pipe := r.client.TxPipeline()
	cmds := make([]*redis.Cmd, len(keys))

	for i, key := range keys {
		cmds[i] = pipe.Do(ctx, "PTTL", key)
	}

	_, err := pipe.Exec(ctx)
	if err != nil {
		return nil, wrapRaw(err)
	}

	out := make([]int64, len(keys))

	for i, cmd := range cmds {
		out[i], err = cmd.Int64()
		if err != nil {
			return nil, wrapRaw(err)
		}
	}

	return out, nil
}

func wrapRaw(err error) error {
	if err != nil {
		return fmt.Errorf("raw: %w", err)
	}

	return nil
}
