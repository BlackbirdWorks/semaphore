package events

import (
	"cmp"
	"fmt"

	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/exporter/redisexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/redisdial"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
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

	// the passwords are kept for the reload's secret comparison: a rotated secret rebuilds the exporter. Every
	// connection of the client reads the secret again when it is made, as the valkey exporter does, so a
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

	dial := redisDialer(conn.Redis, b.Secrets, b.tracing())

	readDial, err := b.redisReader(id, exp, conns, dial)
	if err != nil {
		return builtExporter{}, err
	}

	built := &redisexporter.Exporter{
		Dial:              dial,
		KeyPrefix:         cmp.Or(exp.KeyPrefix, redisexporter.DefaultKeyPrefix),
		HourlyRetention:   ret.hourly,
		DailyRetention:    ret.daily,
		LastUsedRetention: ret.lastUsed,
		Now:               b.Now,
	}

	var readCheck *Check

	if exp.ReadConnection != "" && exp.ReadConnection != exp.Connection {
		read := conns[exp.ReadConnection].Redis
		readCheck = &Check{
			Run: redisReadCheck(readDial), Connection: exp.ReadConnection, Kind: bootstrap.TypeRedis,
			Endpoint: endpointOf(read.Sentinel.Addresses, read.Addresses),
			Proves:   provesConnect, Bound: checkBound(redisConnect(read.Timeouts)),
		}
	}

	return builtExporter{
		readCheck: readCheck,
		Exporter:  built,
		closer:    built,
		usage:     redisUsageSource(built, readDial, ret, b),
		readOnly:  built.ReadOnly,
		usageLost: built.Dropped,
		check: &Check{
			Run: redisCheck(dial), Connection: exp.Connection, Kind: bootstrap.TypeRedis,
			Endpoint: endpointOf(conn.Redis.Sentinel.Addresses, conn.Redis.Addresses),
			Proves:   provesConnect, Bound: checkBound(redisConnect(conn.Redis.Timeouts)),
		},
	}, nil
}

// redisDialer is the dialer of a redis connection with no retries (see redisExporter): the client of the library
// itself, the one the exporter accepts, with the tracing hook of the connection.
func redisDialer(
	conn *bootstrap.RedisConnection, secrets bootstrap.LoadOptions, providers tracing.Providers,
) func() (redis.UniversalClient, error) {
	redisConn := *conn
	redisConn.MaxRetries = new(noRetries)

	return func() (redis.UniversalClient, error) {
		client, dialErr := redisdial.NewClient(&redisConn, secrets, providers)
		if dialErr != nil {
			return nil, fmt.Errorf("redis: %w", dialErr)
		}

		if cluster := client.Cluster(); cluster != nil {
			return cluster, nil
		}

		return client.UniversalClient, nil
	}
}

// redisReader is the dialer of the usage reader: the one of the readConnection when the exporter names one other than
// its own connection, else dial, the one of the exporter. The settings of the connection are part of the identity and
// its passwords are kept for the secret comparison, as for the connection of the exporter. The reader only sends read
// commands, so the connection may be a read-only replica cluster.
func (b Builder) redisReader(
	id *identity, exp *bootstrap.Exporter, conns map[string]bootstrap.Connection,
	dial func() (redis.UniversalClient, error),
) (func() (redis.UniversalClient, error), error) {
	if exp.ReadConnection == "" || exp.ReadConnection == exp.Connection {
		return dial, nil
	}

	conn, err := connectionOf(conns, exp.ReadConnection, bootstrap.TypeRedis)
	if err != nil {
		return nil, fmt.Errorf("readConnection: %w", err)
	}

	if conn.Redis.MaxRetries != nil && *conn.Redis.MaxRetries != noRetries {
		return nil, settingsError("readConnection.maxRetries",
			"must be -1 or unset for a redis usage connection, as for the connection of the exporter")
	}

	err = redisdial.CheckClient(conn.Redis)
	if err != nil {
		return nil, settingsError("readConnection", err.Error())
	}

	passwords, err := redisdial.ResolvePasswords(conn.Redis, b.Secrets)
	if err != nil {
		return nil, fmt.Errorf("%w: readConnection.%w", ErrUnresolvedSecret, err)
	}

	id.addSecret("readConnection.password", conn.Redis.Password, passwords.Password.Reveal())
	id.addSecret("readConnection.sentinel.password", conn.Redis.Sentinel.Password, passwords.Sentinel.Reveal())

	err = b.connectionIdentity(id, exp.ReadConnection, conn)
	if err != nil {
		return nil, err
	}

	return redisDialer(conn.Redis, b.Secrets, b.tracing()), nil
}

// redisUsageSource is the reader source of a redis exporter: it reads, with a client of its own made by readDial, the
// keys that the exporter writes.
func redisUsageSource(
	built *redisexporter.Exporter, readDial func() (redis.UniversalClient, error), ret usageRetention, b Builder,
) *UsageSource {
	return ret.source(openRedisStore(readDial, built.KeyPrefix), b.Now, b.tracing())
}
