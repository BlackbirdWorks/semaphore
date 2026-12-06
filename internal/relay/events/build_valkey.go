package events

import (
	"cmp"
	"context"
	"fmt"
	"io"

	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/valkey"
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

	ret, err := usageRetentions(exp)
	if err != nil {
		return builtExporter{}, err
	}

	built := &valkeyexporter.Exporter{
		Dial:              valkeydial.Dialer(conn.Valkey, b.Secrets, b.tracing()),
		KeyPrefix:         cmp.Or(exp.KeyPrefix, valkeyexporter.DefaultKeyPrefix),
		HourlyRetention:   ret.hourly,
		DailyRetention:    ret.daily,
		LastUsedRetention: ret.lastUsed,
		Now:               b.Now,
	}

	return builtExporter{
		Exporter: built,
		closer:   built,
		usage:    ret.source(openValkeyStore(built), b.Now, b.tracing()),
	}, nil
}

// openValkeyStore opens the reader store of a valkey exporter: it dials with the dialer of the exporter and reads the
// keys of its prefix. The client is closed with the reader.
func openValkeyStore(built *valkeyexporter.Exporter) openUsageStore {
	return func(ctx context.Context) (usage.Store, io.Closer, error) {
		dial := dialWithin(ctx, built.Dial)
		if dial.err != nil {
			return nil, nil, fmt.Errorf("dial: %w", dial.err)
		}

		client := dial.client

		store, err := valkey.New(client, built.KeyPrefix)
		if err != nil {
			client.Close()

			return nil, nil, fmt.Errorf("usage store of prefix %q: %w", built.KeyPrefix, err)
		}

		return store, closeFunc(func() error {
			client.Close()

			return nil
		}), nil
	}
}

// dialed is the result of a dial that runs on its own goroutine.
type dialed[C interface{ Close() }] struct {
	client C
	err    error
}

// dialWithin runs a dial that takes no context and gives up on it when ctx ends first: the open timeout is real, not
// the connect timeout of the client. A client that is made after the caller left is closed by a goroutine of its own.
func dialWithin[C interface{ Close() }](ctx context.Context, dial func() (C, error)) dialed[C] {
	done := make(chan dialed[C], 1)

	go func() {
		client, err := dial()
		done <- dialed[C]{client: client, err: err}
	}()

	select {
	case got := <-done:
		return got
	case <-ctx.Done():
		go func() {
			// the dial that comes after the caller left has nobody to close its client
			if got := <-done; got.err == nil {
				got.client.Close()
			}
		}()

		return dialed[C]{err: fmt.Errorf("%w", context.Cause(ctx))}
	}
}
