package events

import (
	"cmp"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/exporter/redisexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/redisdial"
)

// redisExporter builds the exporter of the usage records of a redis connection. The client is made at the first
// flush, not here: a store that is down when the relay starts or reloads does not stop it, and the flush retries.
// The client is the one of the connection (redisdial), with its tracing hook (no statement is recorded, so no flag
// content reaches a span).
func (b Builder) redisExporter(
	id *identity, exp *bootstrap.Exporter, conns map[string]bootstrap.Connection,
) (builtExporter, error) {
	err := requireUsageEvents(exp, "a redis exporter")
	if err != nil {
		return builtExporter{}, err
	}

	conn, err := connectionOf(conns, exp.Connection, bootstrap.TypeRedis)
	if err != nil {
		return builtExporter{}, err
	}

	err = redisdial.CheckClient(conn.Redis)
	if err != nil {
		return builtExporter{}, settingsError("connection", err.Error())
	}

	// the passwords are part of the identity: a rotated secret rebuilds the exporter
	_, err = b.secret(id, "connection.password", conn.Redis.Password)
	if err != nil {
		return builtExporter{}, err
	}

	_, err = b.secret(id, "connection.sentinel.password", conn.Redis.Sentinel.Password)
	if err != nil {
		return builtExporter{}, err
	}

	err = b.connectionIdentity(id, exp.Connection, conn)
	if err != nil {
		return builtExporter{}, err
	}

	ret, err := usageRetentions(exp)
	if err != nil {
		return builtExporter{}, err
	}

	redisConn, secrets, providers := conn.Redis, b.Secrets, b.tracing()

	built := &redisexporter.Exporter{
		Dial: func() (redis.UniversalClient, error) {
			client, dialErr := redisdial.NewClient(redisConn, secrets, providers)
			if dialErr != nil {
				return nil, fmt.Errorf("redis: %w", dialErr)
			}

			return client, nil
		},
		KeyPrefix:         cmp.Or(exp.KeyPrefix, redisexporter.DefaultKeyPrefix),
		HourlyRetention:   ret.hourly,
		DailyRetention:    ret.daily,
		LastUsedRetention: ret.lastUsed,
		Now:               b.Now,
	}

	return builtExporter{Exporter: built, closer: built, usage: redisUsageSource(built, ret, b)}, nil
}

// redisUsageSource is the reader source of a redis exporter. It is nil until the read adapter of the kind is wired in
// here (it will be ret.source(openRedisStore(built), b.Now, b.tracing()), as the valkey kind does), so the entry writes
// usage and serves no read route.
func redisUsageSource(*redisexporter.Exporter, usageRetention, Builder) *UsageSource { return nil }
