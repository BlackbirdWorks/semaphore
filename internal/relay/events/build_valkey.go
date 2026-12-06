package events

import (
	"cmp"
	"time"

	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
)

// valkeyExporter builds the exporter of the usage records of a valkey connection. The connection is dialled at the
// first flush, not here: a store that is down when the relay starts or reloads does not stop it, and the flush retries.
// The client is the one of the connection (valkeydial), with its tracing hook, so it has every setting that the
// segment store and the flag source of that connection have.
func (b Builder) valkeyExporter(
	id *identity, exp *bootstrap.Exporter, conns map[string]bootstrap.Connection,
) (builtExporter, error) {
	if exp.EventType != EventTypeUsage {
		return builtExporter{}, settingsError("eventType", "must be usage for a valkey exporter")
	}

	conn, err := connectionOf(conns, exp.Connection, bootstrap.TypeValkey)
	if err != nil {
		return builtExporter{}, err
	}

	err = valkeydial.CheckClient(conn.Valkey)
	if err != nil {
		return builtExporter{}, settingsError("connection", err.Error())
	}

	// the passwords are part of the identity: a rotated secret rebuilds the exporter
	_, err = b.secret(id, "connection.password", conn.Valkey.Password)
	if err != nil {
		return builtExporter{}, err
	}

	_, err = b.secret(id, "connection.sentinel.password", conn.Valkey.Sentinel.Password)
	if err != nil {
		return builtExporter{}, err
	}

	err = b.connectionIdentity(id, exp.Connection, conn)
	if err != nil {
		return builtExporter{}, err
	}

	hourly := retentionOf(exp.HourlyBuckets, exp.HourlyRetention, valkeyexporter.DefaultHourlyRetention)
	daily := retentionOf(exp.DailyBuckets, exp.DailyRetention, valkeyexporter.DefaultDailyRetention)

	if hourly == 0 && daily == 0 {
		return builtExporter{}, settingsError("hourlyBuckets", "and dailyBuckets cannot both be false")
	}

	lastUsed := valkeyexporter.DefaultLastUsedRetention
	if exp.LastUsedRetention != nil {
		lastUsed = time.Duration(*exp.LastUsedRetention)
	}

	built := &valkeyexporter.Exporter{
		Dial:            valkeydial.Dialer(conn.Valkey, b.Secrets, b.tracing()),
		KeyPrefix:       cmp.Or(exp.KeyPrefix, valkeyexporter.DefaultKeyPrefix),
		HourlyRetention: hourly,
		DailyRetention:  daily,
		Now:             b.Now,

		LastUsedRetention: lastUsed,
	}

	source := &UsageSource{
		Dial:              built.Dial,
		KeyPrefix:         built.KeyPrefix,
		HourlyRetention:   hourly,
		DailyRetention:    daily,
		LastUsedRetention: lastUsed,
		Now:               b.Now,
	}

	return builtExporter{Exporter: built, closer: built, usage: source}, nil
}

// retentionOf is the retention of a kind of bucket: zero when it is off.
func retentionOf(on *bool, set *bootstrap.Duration, def time.Duration) time.Duration {
	if on != nil && !*on {
		return 0
	}

	if set != nil {
		return time.Duration(*set)
	}

	return def
}
