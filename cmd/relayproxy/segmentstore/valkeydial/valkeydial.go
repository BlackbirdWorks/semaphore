// Package valkeydial is the valkey-go adapter of the segment store port: the [segmentstore.Kind] of the connections of
// type valkey. It is the only place of the relay that builds a valkey-go client for the segments, with its tracing
// hook.
package valkeydial

import (
	"context"
	"crypto/tls"
	"fmt"
	"math"
	"time"

	"github.com/valkey-io/valkey-go"
	"github.com/valkey-io/valkey-go/valkeyotel"
	metricnoop "go.opentelemetry.io/otel/metric/noop"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/segmentstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/segmentstore/dialkit"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// Dialer is the [segmentstore.Kind] of the connections of type valkey.
type Dialer struct{}

var _ segmentstore.Kind = Dialer{}

// New returns the Kind of the valkey connections: the line that registers it in the relay.
func New() Dialer { return Dialer{} }

// Type implements [segmentstore.Kind].
func (Dialer) Type() string { return bootstrap.TypeValkey }

// Capabilities implements [segmentstore.Kind].
func (Dialer) Capabilities() segment.StoreCapabilities { return valkeysegment.Capabilities() }

// Plan implements [segmentstore.Kind]: the dialer of the connection, bounded by timeouts.connect
// ([dialkit.DefaultDialBound] when unset).
func (Dialer) Plan(conn *bootstrap.Connection, env segmentstore.Env) segmentstore.Plan {
	cfg := conn.Valkey
	if cfg == nil {
		return segmentstore.Plan{}
	}

	bound := dialkit.DefaultDialBound
	if cfg.Timeouts != nil {
		bound = dialkit.Bound(cfg.Timeouts.Connect, bound)
	}

	return segmentstore.Plan{
		Dial:        dial(cfg, env.Secrets, env.Tracing),
		DialBound:   bound,
		LookupBound: dialkit.LookupTimeout(cfg.LookupTimeout),
	}
}

// valkeyHandle is a valkey-go client shared by every generation.
type valkeyHandle struct {
	client  valkey.Client
	atomic  *bool
	prefix  string
	timeout time.Duration
}

// ClientOption is the valkey-go option of a connection: the address, the credentials, TLS and the timeouts.
// The relay and the segment tool of the CLI dial with it. The second result is the lookup timeout of the connection.
func ClientOption(
	conn *bootstrap.ValkeyConnection,
	secrets bootstrap.LoadOptions,
) (valkey.ClientOption, time.Duration, error) {
	password, err := conn.Password.Resolve(secrets)
	if err != nil && conn.Password.IsSet() {
		return valkey.ClientOption{}, 0, fmt.Errorf("password: %w", err)
	}

	var tlsCfg *tls.Config

	if dialkit.TLSEnabled(conn.TLS) {
		tlsCfg, err = dialkit.TLSConfig(conn.TLS, secrets)
		if err != nil {
			return valkey.ClientOption{}, 0, fmt.Errorf("tls.caBundleFile: %w", err)
		}
	}

	opt := valkey.ClientOption{
		InitAddress: conn.Addresses, Username: conn.Username, Password: password.Reveal(), TLSConfig: tlsCfg,
		ForceSingleClient: conn.ForceSingleClient,
		// the lookups go through DoMulti, which is never cached: the resolver caches
		DisableCache:     true,
		DisableRetry:     !conn.Retry,
		AlwaysPipelining: conn.Pipelining == "" || conn.Pipelining == bootstrap.PipeliningAlways,
		BlockingPipeline: conn.BlockingPipeline,
	}
	if opt.BlockingPipeline == 0 {
		opt.BlockingPipeline = math.MaxInt // a batch of any size stays on the shared connection
	}

	timeout := dialkit.LookupTimeout(conn.LookupTimeout)
	opt.ConnWriteTimeout = valkeysegment.DefaultConnWriteTimeout(timeout)

	if t := conn.Timeouts; t != nil {
		opt.Dialer.Timeout = dialkit.Duration(t.Connect)

		if io := dialkit.Duration(t.IO); io > 0 {
			opt.ConnWriteTimeout = io
		}
	}

	return opt, timeout, nil
}

func dial(
	conn *bootstrap.ValkeyConnection, secrets bootstrap.LoadOptions, providers tracing.Providers,
) segmentstore.Dialer {
	return func(context.Context) (segmentstore.Handle, error) {
		opt, timeout, err := ClientOption(conn, secrets)
		if err != nil {
			return nil, err
		}

		var client valkey.Client

		if providers.Enabled() {
			client, err = valkeyotel.NewClient(opt, valkeyTracing(providers)...)
		} else {
			client, err = valkey.NewClient(opt)
		}

		if err != nil {
			// the error holds an address: only its class is kept
			return nil, fmt.Errorf("valkey: %w", dialkit.DialClass(err, valkeysegment.ErrUnavailable))
		}

		return &valkeyHandle{
			client: client, prefix: conn.KeyPrefix, timeout: timeout,
			atomic: conn.Atomic,
		}, nil
	}
}

// valkeyTracing are the options of the client of valkeyotel: the tracer provider and the meter provider of the relay.
// The library records a client span for each command (its name is the command, never an argument) and for each
// connection it dials, and its own metrics; it does not record the statement unless an option asks for it, and none
// does. Without a meter provider the metrics go to a provider that records nothing, never to a global one.
func valkeyTracing(providers tracing.Providers) []valkeyotel.Option {
	meter := providers.MeterProvider
	if meter == nil {
		meter = metricnoop.NewMeterProvider()
	}

	return []valkeyotel.Option{
		valkeyotel.WithTracerProvider(providers.TracerProvider),
		valkeyotel.WithMeterProvider(meter),
	}
}

// Bind implements [segmentstore.Handle].
func (h *valkeyHandle) Bind(
	missing segment.MissingKey,
	defs []flagruntime.BoundDefinition,
) (*flagruntime.Binding, error) {
	segs := make(map[string]valkeysegment.SegmentOptions, len(defs))
	for _, def := range defs {
		segs[def.Name] = valkeysegment.SegmentOptions{
			Layout:     valkeysegment.Layout(def.Layout),
			Key:        def.Key,
			VersionKey: def.VersionKey,
		}
	}

	prov, err := valkeysegment.New(h.client, &valkeysegment.Options{
		Segments: segs, KeyPrefix: h.prefix, MissingKey: valkeysegment.MissingKey(missing), Timeout: h.timeout,
		Atomic: h.atomic,
	})
	if err != nil {
		return nil, fmt.Errorf("valkey provider: %w", err)
	}

	return &flagruntime.Binding{Provider: prov, Versioner: prov, Source: prov}, nil
}

// Close implements [segmentstore.Handle].
func (h *valkeyHandle) Close() error {
	h.client.Close()

	return nil
}
