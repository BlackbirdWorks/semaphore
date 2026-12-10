package segmenttest

import (
	"context"
	"errors"
	"fmt"

	"github.com/redis/go-redis/v9"
	"github.com/valkey-io/valkey-go"
)

// ValkeyRaw is a [Raw] over a valkey-go client.
type ValkeyRaw struct{ client valkey.Client }

// NewValkeyRaw returns a [ValkeyRaw] over the client.
func NewValkeyRaw(client valkey.Client) *ValkeyRaw { return &ValkeyRaw{client: client} }

// RedisRaw is a [Raw] over a go-redis client.
type RedisRaw struct{ client redis.UniversalClient }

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
	if valkey.IsValkeyNil(err) {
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

func wrapRaw(err error) error {
	if err != nil {
		return fmt.Errorf("raw: %w", err)
	}

	return nil
}
