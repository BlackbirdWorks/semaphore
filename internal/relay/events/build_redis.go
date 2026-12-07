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

	// the passwords are part of the identity: a rotated secret rebuilds the exporter. They are read once: the first
	// connection of the exporter or of its reader logs in with these same values, not with a second read, so the
	// identity names the credentials of that login. Later connections read the secret again, as the valkey exporter
	// does, so a rotated password is picked up when a client reconnects (not with sentinels, as there).
	passwords, err := redisdial.ResolvePasswords(conn.Redis, b.Secrets)
	if err != nil {
		return builtExporter{}, fmt.Errorf("%w: connection.%w", ErrUnresolvedSecret, err)
	}

	id.addSecret("connection.password", conn.Redis.Password, passwords.Password.Reveal())
	id.addSecret("connection.sentinel.password", conn.Redis.Sentinel.Password, passwords.Sentinel.Reveal())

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
			client, dialErr := redisdial.NewClientWith(redisConn, passwords, secrets, providers)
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

// redisUsageSource is the reader source of a redis exporter: it reads, with the client of the exporter, the keys that
// the exporter writes.
func redisUsageSource(built *redisexporter.Exporter, ret usageRetention, b Builder) *UsageSource {
	return ret.source(openRedisStore(built), b.Now, b.tracing())
}
