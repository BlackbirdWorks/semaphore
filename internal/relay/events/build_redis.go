package events

import (
	"cmp"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/exporter/redisexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/redisdial"
)

// noRetries is the go-redis MaxRetries that turns the retries off.
const noRetries = -1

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

	// the transaction of the exporter must never be sent again by the client: a lost answer is settled by the delivery
	// marker of the exporter, and a resend after a read timeout would count twice. The exporter refuses a client that
	// retries, so a connection that asks for retries is refused here, with its key.
	if conn.Redis.MaxRetries != nil && *conn.Redis.MaxRetries != noRetries {
		return builtExporter{}, settingsError("connection.maxRetries",
			"must be -1 or unset for a redis usage exporter: a resent transaction counts twice")
	}

	err = redisdial.CheckClient(conn.Redis)
	if err != nil {
		return builtExporter{}, settingsError("connection", err.Error())
	}

	// the passwords are part of the identity: a rotated secret rebuilds the exporter. The identity names the value read
	// here; every connection of the client reads the secret again when it is made, as the valkey exporter does, so a
	// rotated password is picked up when a client reconnects (not with sentinels, as there).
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

	redisConn, secrets, providers := *conn.Redis, b.Secrets, b.tracing()
	redisConn.MaxRetries = new(noRetries)

	built := &redisexporter.Exporter{
		Dial: func() (redis.UniversalClient, error) {
			client, dialErr := redisdial.NewClient(&redisConn, secrets, providers)
			if dialErr != nil {
				return nil, fmt.Errorf("redis: %w", dialErr)
			}

			if cluster := client.Cluster(); cluster != nil {
				return cluster, nil
			}

			// the client of the library itself: the exporter accepts no wrapper type
			return client.UniversalClient, nil
		},
		KeyPrefix:         cmp.Or(exp.KeyPrefix, redisexporter.DefaultKeyPrefix),
		HourlyRetention:   ret.hourly,
		DailyRetention:    ret.daily,
		LastUsedRetention: ret.lastUsed,
		Now:               b.Now,
	}

	return builtExporter{
		Exporter: built,
		closer:   built,
		usage:    redisUsageSource(built, ret, b),
		readOnly: built.ReadOnly,
	}, nil
}

// redisUsageSource is the reader source of a redis exporter: it reads, with the client of the exporter, the keys that
// the exporter writes.
func redisUsageSource(built *redisexporter.Exporter, ret usageRetention, b Builder) *UsageSource {
	return ret.source(openRedisStore(built), b.Now, b.tracing())
}
