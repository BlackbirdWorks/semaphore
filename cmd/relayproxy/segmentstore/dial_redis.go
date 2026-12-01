package segmentstore

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/extra/redisotel/v9"
	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

var errNoCertificate = errors.New("no certificate in the file")

// redisHandle is a go-redis client shared by every generation.
type redisHandle struct {
	client  redis.UniversalClient
	atomic  *bool
	prefix  string
	timeout time.Duration
	script  bool
}

// RedisOptions is the go-redis option of a connection: the addresses, the credentials, TLS and the timeouts. The relay
// and the segment tool of the CLI dial with it.
func RedisOptions(conn *bootstrap.RedisConnection, secrets bootstrap.LoadOptions) (*redis.UniversalOptions, error) {
	password, err := conn.Password.Resolve(secrets)
	if err != nil && conn.Password.IsSet() {
		return nil, fmt.Errorf("password: %w", err)
	}

	var tlsCfg *tls.Config

	if tlsEnabled(conn.TLS) {
		tlsCfg, err = tlsConfig(conn.TLS, secrets)
		if err != nil {
			return nil, err
		}
	}

	opts := &redis.UniversalOptions{
		Addrs: conn.Addresses, DB: conn.DB, Username: conn.Username, Password: password.Reveal(),
		TLSConfig: tlsCfg, IsClusterMode: conn.Cluster, ContextTimeoutEnabled: true,
	}
	if conn.MaxRetries != nil {
		opts.MaxRetries = *conn.MaxRetries
	}

	if conn.PoolSize != nil {
		opts.PoolSize = *conn.PoolSize
	}

	if t := conn.Timeouts; t != nil {
		opts.DialTimeout, opts.ReadTimeout, opts.WriteTimeout = durationOf(t.Connect), durationOf(t.Read),
			durationOf(t.Write)
	}

	return opts, nil
}

func redisDialer(conn *bootstrap.RedisConnection, secrets bootstrap.LoadOptions, providers tracing.Providers) Dialer {
	return func(ctx context.Context) (Handle, error) {
		opts, err := RedisOptions(conn, secrets)
		if err != nil {
			return nil, err
		}

		// go-redis connects on the first command, so one probe tells a store that cannot be reached (the connection is
		// an error and the loop dials again) from one that can: a store that nothing contacted must not read healthy.
		client := redis.NewUniversalClient(opts)

		if providers.Enabled() {
			err = redisotel.InstrumentTracing(client, redisTracing(providers)...)
			if err != nil {
				_ = client.Close()

				return nil, fmt.Errorf("instrument the redis client: %w", err)
			}
		}

		err = client.Ping(ctx).Err()
		if err != nil && !serverReplied(err) {
			_ = client.Close()

			return nil, fmt.Errorf("probe the redis store: %w", dialClass(err))
		}

		return &redisHandle{
			client:  client,
			prefix:  conn.KeyPrefix,
			atomic:  conn.Atomic,
			script:  conn.Script,
			timeout: lookupTimeout(conn.LookupTimeout),
		}, nil
	}
}

// redisTracing are the options of the tracing hook of go-redis: a client span for each command and pipeline, a child of
// the span of the context of the call. The statement is not recorded (go-redis records the whole command, the values of
// the members included), and neither is the source line of the caller.
func redisTracing(providers tracing.Providers) []redisotel.TracingOption {
	return []redisotel.TracingOption{
		redisotel.WithTracerProvider(providers.TracerProvider),
		redisotel.WithDBStatement(false),
		redisotel.WithCallerEnabled(false),
	}
}

// serverReplied reports whether err is a reply of the server (a permission or authentication error included: the
// documented read-only ACL has no PING). Only that the store answered counts: a dial error, a timeout, an end of
// stream or a cancelled context is a store that cannot be reached.
func serverReplied(err error) bool {
	var reply redis.Error

	return errors.As(err, &reply)
}

func durationOf(d *bootstrap.Duration) time.Duration {
	if d == nil {
		return 0
	}

	return time.Duration(*d)
}

// Bind implements [Handle].
func (h *redisHandle) Bind(
	missing segment.MissingKey,
	defs []flagruntime.BoundDefinition,
) (*flagruntime.Binding, error) {
	segs := make(map[string]redissegment.SegmentOptions, len(defs))
	for _, def := range defs {
		segs[def.Name] = redissegment.SegmentOptions{
			Layout: redissegment.Layout(def.Layout), Key: def.Key, VersionKey: def.VersionKey,
		}
	}

	prov, err := redissegment.New(h.client, &redissegment.Options{
		Segments:   segs,
		KeyPrefix:  h.prefix,
		MissingKey: redissegment.MissingKey(missing),
		Atomic:     h.atomic,
		Script:     h.script,
		Timeout:    h.timeout,
	})
	if err != nil {
		return nil, fmt.Errorf("redis provider: %w", err)
	}

	return &flagruntime.Binding{Provider: prov, Versioner: prov, Source: prov}, nil
}

// Close implements [Handle].
func (h *redisHandle) Close() error {
	err := h.client.Close()
	if err != nil {
		return fmt.Errorf("close the redis client: %w", err)
	}

	return nil
}

// lookupTimeout is the timeout of one lookup call: the setting of the connection, 100ms when unset.
func lookupTimeout(d *bootstrap.Duration) time.Duration {
	if d == nil {
		return bootstrap.DefaultLookupTimeout
	}

	return time.Duration(*d)
}
