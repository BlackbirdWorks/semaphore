package segmentstore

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
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// valkeyHandle is a valkey-go client shared by every generation.
type valkeyHandle struct {
	client  valkey.Client
	atomic  *bool
	prefix  string
	timeout time.Duration
}

// ValkeyClientOption is the valkey-go option of a connection: the address, the credentials, TLS and the timeouts.
// The relay and the segment tool of the CLI dial with it. The second result is the lookup timeout of the connection.
func ValkeyClientOption(
	conn *bootstrap.ValkeyConnection,
	secrets bootstrap.LoadOptions,
) (valkey.ClientOption, time.Duration, error) {
	password, err := conn.Password.Resolve(secrets)
	if err != nil && conn.Password.IsSet() {
		return valkey.ClientOption{}, 0, fmt.Errorf("password: %w", err)
	}

	var tlsCfg *tls.Config

	if tlsEnabled(conn.TLS) {
		tlsCfg, err = tlsConfig(conn.TLS, secrets)
		if err != nil {
			return valkey.ClientOption{}, 0, err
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

	timeout := lookupTimeout(conn.LookupTimeout)
	opt.ConnWriteTimeout = valkeysegment.DefaultConnWriteTimeout(timeout)

	if t := conn.Timeouts; t != nil {
		opt.Dialer.Timeout = durationOf(t.Connect)

		if io := durationOf(t.IO); io > 0 {
			opt.ConnWriteTimeout = io
		}
	}

	return opt, timeout, nil
}

func valkeyDialer(conn *bootstrap.ValkeyConnection, secrets bootstrap.LoadOptions, providers tracing.Providers) Dialer {
	return func(context.Context) (Handle, error) {
		opt, timeout, err := ValkeyClientOption(conn, secrets)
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
			return nil, fmt.Errorf("valkey: %w", dialClass(err))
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

// Bind implements [Handle].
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

// Close implements [Handle].
func (h *valkeyHandle) Close() error {
	h.client.Close()

	return nil
}
