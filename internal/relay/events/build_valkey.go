package events

import (
	"cmp"
	"context"
	"fmt"
	"io"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
	"github.com/blackbirdworks/semaphore/pkgs/cloudtimeout"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkeystore"
)

// valkeyExporter builds the exporter of the usage records of a valkey connection. The connection is dialled at the
// first flush, not here: a store that is down when the relay starts or reloads does not stop it, and the flush retries.
// The client is the one of the connection (valkeydial), with its tracing hook, so it has every setting that the
// segment store and the flag source of that connection have.
func (b Builder) valkeyExporter(
	id *identity, exp *bootstrap.Exporter, conns map[string]bootstrap.Connection,
) (builtExporter, error) {
	err := requireUsageEvents(exp, "a valkey exporter")
	if err != nil {
		return builtExporter{}, err
	}

	conn, err := connectionOf(conns, exp.Connection, bootstrap.TypeValkey)
	if err != nil {
		return builtExporter{}, err
	}

	err = valkeydial.CheckClient(conn.Valkey)
	if err != nil {
		return builtExporter{}, settingsError("connection", err.Error())
	}

	// the passwords are kept for the reload's secret comparison: a rotated secret rebuilds the exporter. The dial
	// reads them through the same function.
	creds, err := valkeydial.ResolveCredentials(conn.Valkey, b.Secrets)
	if err != nil {
		return builtExporter{}, fmt.Errorf("%w: connection.%w", ErrUnresolvedSecret, err)
	}

	id.addSecret("connection.password", conn.Valkey.Password, creds.Password.Reveal())
	id.addSecret("connection.sentinel.password", conn.Valkey.Sentinel.Password, creds.SentinelPassword.Reveal())

	err = b.connectionIdentity(id, exp.Connection, conn)
	if err != nil {
		return builtExporter{}, err
	}

	ret, err := usageRetentions(exp)
	if err != nil {
		return builtExporter{}, err
	}

	dial := valkeydial.Dialer(conn.Valkey, b.Secrets, b.tracing())

	readDial, err := b.valkeyReader(id, exp, conns, dial)
	if err != nil {
		return builtExporter{}, err
	}

	built := &valkeyexporter.Exporter{
		Dial:              dial,
		KeyPrefix:         cmp.Or(exp.KeyPrefix, valkeyexporter.DefaultKeyPrefix),
		HourlyRetention:   ret.hourly,
		DailyRetention:    ret.daily,
		LastUsedRetention: ret.lastUsed,
		Now:               b.Now,
	}

	var readCheck *Check

	if exp.ReadConnection != "" && exp.ReadConnection != exp.Connection {
		read := conns[exp.ReadConnection].Valkey
		readCheck = &Check{
			Run: valkeyReadCheck(readDial), Connection: exp.ReadConnection, Kind: bootstrap.TypeValkey,
			Endpoint: endpointOf(read.Sentinel.Addresses, read.Addresses),
			Proves:   provesConnect, Bound: checkBound(valkeyConnect(read.Timeouts)),
		}
	}

	return builtExporter{
		readCheck: readCheck,
		Exporter:  built,
		closer:    built,
		usage:     ret.source(openValkeyStore(readDial, built.KeyPrefix), b.Now, b.tracing()),
		readOnly:  built.ReadOnly,
		usageLost: built.Dropped,
		check: &Check{
			Run: valkeyCheck(dial), Connection: exp.Connection, Kind: bootstrap.TypeValkey,
			Endpoint: endpointOf(conn.Valkey.Sentinel.Addresses, conn.Valkey.Addresses),
			Proves:   "connect,transactions", Bound: checkBound(valkeyConnect(conn.Valkey.Timeouts)),
		},
	}, nil
}

// valkeyReader is the dialer of the usage reader: the one of the readConnection when the exporter names one other
// than its own connection, else dial, the one of the exporter. The settings of the connection are part of the
// identity and its passwords are kept for the secret comparison, as for the connection of the exporter. The reader
// only sends read commands, so the connection may be a read-only replica cluster.
func (b Builder) valkeyReader(
	id *identity, exp *bootstrap.Exporter, conns map[string]bootstrap.Connection, dial func() (valkey.Client, error),
) (func() (valkey.Client, error), error) {
	if exp.ReadConnection == "" || exp.ReadConnection == exp.Connection {
		return dial, nil
	}

	conn, err := connectionOf(conns, exp.ReadConnection, bootstrap.TypeValkey)
	if err != nil {
		return nil, fmt.Errorf("readConnection: %w", err)
	}

	err = valkeydial.CheckClient(conn.Valkey)
	if err != nil {
		return nil, settingsError("readConnection", err.Error())
	}

	creds, err := valkeydial.ResolveCredentials(conn.Valkey, b.Secrets)
	if err != nil {
		return nil, fmt.Errorf("%w: readConnection.%w", ErrUnresolvedSecret, err)
	}

	id.addSecret("readConnection.password", conn.Valkey.Password, creds.Password.Reveal())
	id.addSecret("readConnection.sentinel.password", conn.Valkey.Sentinel.Password, creds.SentinelPassword.Reveal())

	err = b.connectionIdentity(id, exp.ReadConnection, conn)
	if err != nil {
		return nil, err
	}

	return valkeydial.Dialer(conn.Valkey, b.Secrets, b.tracing()), nil
}

// openValkeyStore opens the reader store of a valkey exporter: it dials with the dialer and reads the keys of the
// prefix. The client is its own (never the one of the exporter) and is closed with the reader.
func openValkeyStore(dialer func() (valkey.Client, error), keyPrefix string) openUsageStore {
	return func(ctx context.Context) (usage.Store, io.Closer, error) {
		dial := DialWithin(ctx, dialer)
		if dial.Err != nil {
			return nil, nil, fmt.Errorf("dial: %w", dial.Err)
		}

		client := dial.Client

		store, err := valkeystore.New(
			client,
			valkeystore.WithKeyPrefix(keyPrefix),
			valkeystore.WithReadTimeout(cloudtimeout.Default),
		)
		if err != nil {
			client.Close()

			return nil, nil, fmt.Errorf("usage store of prefix %q: %w", keyPrefix, err)
		}

		return store, closeFunc(func() error {
			client.Close()

			return nil
		}), nil
	}
}
