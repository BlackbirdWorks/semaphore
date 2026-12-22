// Package valkeydial is the valkey-go adapter of the segment store port: the [segmentstore.Kind] of the connections of
// type valkey. It is the only place of the relay that builds a valkey-go client for the segments, with its tracing
// hook.
package valkeydial

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"weak"

	"github.com/valkey-io/valkey-go"
	"github.com/valkey-io/valkey-go/valkeyotel"
	"go.opentelemetry.io/otel/metric/noop"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialkit"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/pkgs/valkeyerr"
)

// The limits of the ranges of the client section: the sizes of the library that it allocates up front, in bytes and
// connections, and the spans of time. A connection holds a read and a write buffer, so the most buffer memory that
// the ranges allow is the largest count of connections (a pool of 256) times two buffers of 1 MiB: 512 MiB.
const (
	ringScaleMin   = 8
	ringScaleMax   = 14
	multiplexMax   = 4
	bufferMin      = 1 << 10
	bufferMax      = 1 << 20
	cacheMax       = 1 << 30
	poolMax        = 256
	redirectsMax   = 100
	second, minute = int64(time.Second), int64(time.Minute)
	hour           = int64(time.Hour)
	day            = 24 * hour
)

// The reasons that a key of the client section is refused. A client section tunes a connection: it never changes where
// the connection goes, how it logs in, the topology mode, or which node answers a read.
const (
	reasonSecret   = "a secret is never written inline: use password (a secret reference)"
	reasonReplicas = "replica reads can deliver an older flag state, and the relay keeps the newest state"
	reasonSentinel = "the master and the sentinels change where the connection goes and carry credentials: use sentinel"
	reasonTopology = "the client section never changes where the connection goes or the topology mode: use addresses"
)

// The retry delay of the connection. The library retries a server that answers LOADING until the deadline of the call,
// and the store would then report a timeout instead of the answer of the server. Here a loading server is retried on
// the schedule of the library, an exponential backoff of 2^attempts microseconds up to one second, until the waits
// that the schedule has added up reach loadingBound (the last wait is cut to what is left of it); then its answer is
// returned (the store maps it to a retryable "error"). The bound is the smaller of one second and half of the shortest
// read deadline that the connection names (timeouts.io, lookupTimeout), so the answer always comes back well before
// the deadline. Every other failure waits
// the same schedule with no bound, as the library does; its jitter (the library adds up to the same amount again at
// random) is not copied, because the default delay function of the library is not exported.
const (
	maxRetryDelay   = time.Second
	maxBackoffShift = 20
	// halfOf is the share of a read deadline that a loading server may use.
	halfOf = 2
)

// topologyRefresh is how often valkey-go asks the sentinels again which node is the master. valkey-go follows a
// failover by the +switch-master event; without this check a single missed event keeps the client on a demoted
// master until a restart, which would serve an older state.
const topologyRefresh = 5 * time.Second

var _ segmentstore.Kind = Kind{}

// Kind is the [segmentstore.Kind] of the connections of type valkey.
type Kind struct{}

// valkeyHandle is a valkey-go client shared by every generation.
type valkeyHandle struct {
	tracing tracing.Providers
	client  valkey.Client
	// reconnects counts the background reconnects of every provider of the connection.
	reconnects *valkeysegment.ReconnectStats
	logger     *slog.Logger
	atomic     *bool
	prefix     string
	providers  []weak.Pointer[valkeysegment.Provider]
	mu         sync.Mutex
	timeout    time.Duration
	// connect is timeouts.connect: the bound of the reconnect that the provider starts when lookups cannot open a lost
	// connection under their own, shorter timeout.
	connect time.Duration
	closed  bool
}

// Credentials are the secrets of a valkey connection, read from the files and variables that the connection names.
type Credentials struct {
	// Password is the password of the server: empty when the connection names no password.
	Password secret.Secret
	// SentinelPassword is the password of the sentinels: empty when the connection names none.
	SentinelPassword secret.Secret
}

// firstDialError remembers the first error of the network dial of a client.
type firstDialError struct{ err atomic.Pointer[error] }

// New returns the Kind of the valkey connections: the line that registers it in the relay.
func New() Kind { return Kind{} }

// Type implements [segmentstore.Kind].
func (Kind) Type() string { return bootstrap.TypeValkey }

// Capabilities implements [segmentstore.Kind].
func (Kind) Capabilities() segment.StoreCapabilities { return valkeysegment.Capabilities() }

// Plan implements [segmentstore.Kind]: the dialer of the connection, bounded by timeouts.connect
// ([dialkit.DefaultDialBound] when unset).
func (Kind) Plan(conn *bootstrap.Connection, env *segmentstore.Env) segmentstore.Plan {
	cfg := conn.Valkey
	if cfg == nil {
		return segmentstore.Plan{}
	}

	bound := dialkit.DefaultDialBound
	if cfg.Timeouts != nil {
		bound = dialkit.Bound(cfg.Timeouts.Connect, bound)
	}

	// the counts belong to the connection, not to a generation of the segments: they only grow
	reconnects := &valkeysegment.ReconnectStats{}

	return segmentstore.Plan{
		Dial:        dial(cfg, env.Secrets, env.Tracing, reconnects, env.Logger),
		Reconnects:  reconnects.Snapshot,
		DialBound:   bound,
		LookupBound: dialkit.LookupTimeout(cfg.LookupTimeout),
		Endpoint:    connectcheck.Join(endpointAddresses(cfg.Sentinel.Addresses, cfg.Addresses)),
		InitClass:   initClass,
	}
}

// ClientPolicy classifies the fields of [valkey.ClientOption] for the client section of a connection: the ones the
// connection has a setting of its own for, the credentials, the ones that change where or how the client connects or
// which node answers a read, and every size that the library allocates or panics on get a refusal or a range. A test
// walks the struct and fails when a field with a credential-like name is in neither list, or a numeric field has no
// range.
func ClientPolicy() optyaml.Policy {
	return optyaml.Policy{
		Refused: map[string]string{
			"InitAddress":       "use addresses",
			"Username":          "use username",
			"Password":          reasonSecret,
			"AuthCredentialsFn": reasonSecret,
			"TLSConfig":         "use tls",
			"ForceSingleClient": "use forceSingleClient",
			"DisableRetry":      "use retry",
			"RetryDelay":        "the relay bounds the retry of a server that is loading",
			"DisableCache":      "the relay presets it: it reads the server state, never a cached value",
			"AlwaysPipelining":  "use pipelining",
			"BlockingPipeline":  "use blockingPipeline",
			"ConnWriteTimeout":  "use timeouts.io",
			"Dialer.Timeout":    "use timeouts.connect",
			"SelectDB":          "use db",
			"Sentinel":          reasonSentinel,
			"Standalone":        reasonTopology + " (and replica reads can deliver an older flag state)",
			"ReplicaOnly":       reasonReplicas,
			"SendToReplicas":    reasonReplicas,
			"ReplicaSelector":   reasonReplicas,
			"ReadNodeSelector":  reasonReplicas,
		},
		ReviewedSafe: map[string]string{},
		// The ranges keep the library from allocating a huge ring or buffer up front (RingScaleEachConn is the exponent
		// of a ring of 2^N nodes per connection: from 40 up it runs out of memory, from 64 up it panics inside the
		// library), and keep the connection count and the buffers per connection at a size that a relay can hold.
		Bounds: map[string]optyaml.Range{
			// the library default is 10; below 8 it advises against
			"RingScaleEachConn": {Min: ringScaleMin, Max: ringScaleMax},
			// 2^N connections; the library allows 8 (256)
			"PipelineMultiplex":                   {Min: 0, Max: multiplexMax},
			"ReadBufferEachConn":                  {Min: bufferMin, Max: bufferMax},
			"WriteBufferEachConn":                 {Min: bufferMin, Max: bufferMax},
			"CacheSizeEachConn":                   {Min: bufferMin, Max: cacheMax},
			"BlockingPoolSize":                    {Min: 1, Max: poolMax},
			"BlockingPoolMinSize":                 {Min: 0, Max: poolMax},
			"BlockingPoolCleanup":                 {Min: second, Max: day},
			"ConnLifetime":                        {Min: second, Max: day},
			"MaxFlushDelay":                       {Min: 0, Max: second},
			"ClusterOption.ShardsRefreshInterval": {Min: second, Max: day},
			"ClusterOption.MaxMovedRedirections":  {Min: 0, Max: redirectsMax},
			"Dialer.FallbackDelay":                {Min: 0, Max: minute},
			"Dialer.KeepAlive":                    {Min: second, Max: hour},
			"Dialer.KeepAliveConfig.Idle":         {Min: second, Max: hour},
			"Dialer.KeepAliveConfig.Interval":     {Min: second, Max: hour},
			"Dialer.KeepAliveConfig.Count":        {Min: 1, Max: redirectsMax},
		},
	}
}

// ResolveCredentials reads the secrets of a connection. It is the one place that does: every dial of the connection
// (the flag source, the segments, the usage exporter and its reader, the segment tool of the CLI) goes through it, and
// the check of the settings before the start is a call of it, so a start and a dial never read differently. A dial
// reads again, so a rotated file is picked up when the client reconnects.
// A secret that the connection names but that reads as nothing or only white space is an error that names the setting
// and carries nothing of the value: it must never become a login without a password. A connection that names no
// password has none, and that is valid. A trailing line break of a file is not part of the secret.
func ResolveCredentials(conn *bootstrap.ValkeyConnection, secrets bootstrap.LoadOptions) (Credentials, error) {
	password, err := resolveSecret(conn.Password, "password", secrets)
	if err != nil {
		return Credentials{}, err
	}

	sentinelPassword, err := resolveSecret(conn.Sentinel.Password, "sentinel.password", secrets)
	if err != nil {
		return Credentials{}, err
	}

	return Credentials{Password: password, SentinelPassword: sentinelPassword}, nil
}

func resolveSecret(
	ref bootstrap.Secret, setting string, secrets bootstrap.LoadOptions,
) (secret.Secret, error) {
	if !ref.IsSet() {
		return secret.Secret{}, nil
	}

	value, err := ref.Resolve(secrets)
	if err != nil {
		return secret.Secret{}, fmt.Errorf("%s: %w", setting, err)
	}

	if strings.TrimSpace(value.Reveal()) == "" {
		return secret.Secret{},
			fmt.Errorf("%s: %w: the value is empty", setting, bootstrap.ErrSecretUnresolved)
	}

	return value, nil
}

// ClientOption is the valkey-go option of a connection: the address, the credentials, TLS and the timeouts, then the
// keys of its client section (strict, typed, see [optyaml.Decode]).
// The relay and the segment tool of the CLI dial with it. The second result is the lookup timeout of the connection.
func ClientOption(
	conn *bootstrap.ValkeyConnection,
	secrets bootstrap.LoadOptions,
) (valkey.ClientOption, time.Duration, error) {
	creds, err := ResolveCredentials(conn, secrets)
	if err != nil {
		return valkey.ClientOption{}, 0, err
	}

	var tlsCfg *tls.Config

	if dialkit.TLSEnabled(conn.TLS) {
		tlsCfg, err = dialkit.TLSConfig(conn.TLS, secrets)
		if err != nil {
			return valkey.ClientOption{}, 0, fmt.Errorf("tls.caBundleFile: %w", err)
		}
	}

	opt := valkey.ClientOption{
		InitAddress:       conn.Addresses,
		SelectDB:          conn.DB,
		Username:          conn.Username,
		Password:          creds.Password.Reveal(),
		TLSConfig:         tlsCfg,
		ForceSingleClient: conn.ForceSingleClient,
		// the lookups go through DoMulti, which is never cached: the resolver caches
		DisableCache:     true,
		DisableRetry:     !conn.Retry.NetworkRetry(),
		AlwaysPipelining: conn.Pipelining == bootstrap.PipeliningAlways,
		BlockingPipeline: conn.BlockingPipeline,
		RetryDelay:       retryDelayFor(loadingBound(conn)),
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

	if conn.Password.IsSet() && !conn.Sentinel.IsSet() {
		// valkey-go calls the function for every connection it opens, so a reconnect reads the secret again and picks
		// up a rotated password. With sentinels it is not set: the library hands the same function to the connections
		// to the sentinels, which log in with another password, so there the passwords stay as the library takes
		// them, read now.
		opt.Password, opt.AuthCredentialsFn = "", func(valkey.AuthCredentialsContext) (valkey.AuthCredentials, error) {
			fresh, freshErr := ResolveCredentials(conn, secrets)
			if freshErr != nil {
				return valkey.AuthCredentials{}, freshErr
			}

			return valkey.AuthCredentials{Username: conn.Username, Password: fresh.Password.Reveal()}, nil
		}
	}

	if sentinel := &conn.Sentinel; sentinel.IsSet() {
		sentinelOpt := sentinelOption(sentinel, creds, tlsCfg, conn.Timeouts)

		// valkey-go asks the sentinels (InitAddress) for the master and follows a failover; ReplicaOnly and
		// SendToReplicas stay off, so every command goes to the master
		opt.InitAddress, opt.Sentinel = sentinel.Addresses, sentinelOpt
	}

	// the keys of the client section are the options that no setting above covers; those are refused
	err = optyaml.Decode(&opt, conn.Client, ClientPolicy())
	if err != nil {
		return valkey.ClientOption{}, 0, fmt.Errorf("valkey client: %w", err)
	}

	return opt, timeout, nil
}

// CheckClient checks the client section of a connection as [ClientOption] does, and nothing else: no secret is
// resolved, no file is read and no client is made. It is for the check of a file before the relay starts.
func CheckClient(conn *bootstrap.ValkeyConnection) error {
	err := optyaml.Decode(&valkey.ClientOption{}, conn.Client, ClientPolicy())
	if err != nil {
		return fmt.Errorf("valkey client: %w", err)
	}

	return nil
}

// backoff is the delay before the retry that follows the failure number attempts of a call (the first failure is 1).
func backoff(attempts int) time.Duration {
	return min(maxRetryDelay, time.Duration(1<<min(maxBackoffShift, attempts))*time.Microsecond)
}

// loadingBound is how long a call keeps retrying a server that is loading.
func loadingBound(conn *bootstrap.ValkeyConnection) time.Duration {
	bound := maxRetryDelay

	if conn.LookupTimeout != nil {
		bound = min(bound, time.Duration(*conn.LookupTimeout)/halfOf)
	}

	if t := conn.Timeouts; t != nil && dialkit.Duration(t.IO) > 0 {
		bound = min(bound, dialkit.Duration(t.IO)/halfOf)
	}

	return bound
}

// retryDelayFor is [valkey.ClientOption.RetryDelay] of a connection: a negative delay means no retry. It only runs when
// the retry of the connection is on, and the client section cannot set it (a function has no YAML form). The waits of a
// loading server add up to the bound exactly: the last one is cut to what is left of it.
func retryDelayFor(bound time.Duration) valkey.RetryDelayFn {
	return func(attempts int, _ valkey.Completed, err error) time.Duration {
		delay := backoff(attempts)

		reply, isReply := valkeyerr.Reply(err)
		if !isReply || !reply.IsLoading() {
			return delay
		}

		var waited time.Duration

		for failure := 1; failure < attempts; failure++ {
			waited += min(backoff(failure), max(bound-waited, 0))
		}

		if waited >= bound {
			return -1
		}

		return min(delay, bound-waited)
	}
}

// sentinelOption is the valkey-go Sentinel option of a connection: the master set, the login of the sentinels, and the
// TLS setting and the connect timeout of the connection (the sentinels and the master share them).
func sentinelOption(
	sentinel *bootstrap.StoreSentinel, creds Credentials, tlsCfg *tls.Config, timeouts *bootstrap.ValkeyTimeouts,
) valkey.SentinelOption {
	opt := valkey.SentinelOption{
		MasterSet: sentinel.MasterName, Username: sentinel.Username, Password: creds.SentinelPassword.Reveal(),
		TLSConfig: tlsCfg, TopologyRefreshInterval: topologyRefresh,
	}
	if timeouts != nil {
		opt.Dialer.Timeout = dialkit.Duration(timeouts.Connect)
	}

	return opt
}

// connectBound is timeouts.connect of the connection, [dialkit.DefaultDialBound] when unset.
func connectBound(conn *bootstrap.ValkeyConnection) time.Duration {
	if conn.Timeouts == nil {
		return dialkit.DefaultDialBound
	}

	return dialkit.Bound(conn.Timeouts.Connect, dialkit.DefaultDialBound)
}

func dial(
	conn *bootstrap.ValkeyConnection, secrets bootstrap.LoadOptions, providers tracing.Providers,
	reconnects *valkeysegment.ReconnectStats, logger *slog.Logger,
) segmentstore.Dialer {
	return func(context.Context) (segmentstore.Handle, error) {
		client, err := Dialer(conn, secrets, providers)()
		if err != nil {
			return nil, err
		}

		return &valkeyHandle{
			client: client, prefix: conn.KeyPrefix, timeout: dialkit.LookupTimeout(conn.LookupTimeout),
			atomic: conn.Atomic, tracing: providers, connect: connectBound(conn), reconnects: reconnects,
			logger: logger,
		}, nil
	}
}

// Dialer is the function that makes the valkey-go client of a connection, with the tracing hook when the providers are
// enabled. The client takes every setting of the connection (the addresses, the credentials, TLS, the timeouts, the
// pipelining and the retries) through [ClientOption], so the flag source and the segment store of one connection are
// dialled by one code path, with whatever pipelining the connection says. valkey-go connects when the client is made,
// so a reader that must not connect before its first read calls the function then. A failure is the class of the
// failure only, never an address; a login that the server refuses is [dialkit.ErrCredentials]. The caller closes the
// client.
func Dialer(
	conn *bootstrap.ValkeyConnection, secrets bootstrap.LoadOptions, providers tracing.Providers,
) func() (valkey.Client, error) {
	return func() (valkey.Client, error) {
		opt, _, err := ClientOption(conn, secrets)
		if err != nil {
			return nil, err
		}

		var client valkey.Client

		// the first dial error of the client: valkey-go keeps one error slot for the connection, and a command
		// or a closing client can overwrite it with a plain error (closing, canceled) before NewClient returns it,
		// which would hide that the connection was refused
		dialled := &firstDialError{}
		opt.DialCtxFn = dialled.wrap(opt.DialCtxFn)

		if providers.Enabled() {
			client, err = valkeyotel.NewClient(opt, valkeyTracing(providers)...)
		} else {
			client, err = valkey.NewClient(opt)
		}

		if err != nil {
			err = knownSentinel(dialled.prefer(err))

			// a secret that the connection could not read (a password file that is empty now) is a setting to fix,
			// not an outage: it is named by its setting, never by its value
			_, secretErr := ResolveCredentials(conn, secrets)
			if secretErr != nil {
				return nil, fmt.Errorf("valkey: %w", secretErr)
			}

			// the error holds an address: only its class is kept
			reply, replied := errors.AsType[*valkey.ValkeyError](err)
			if replied && refusedLogin(reply.Error()) {
				return nil, fmt.Errorf("valkey: %w", dialkit.ErrCredentials)
			}

			return nil, fmt.Errorf(
				"valkey: %w",
				connectcheck.Tag(dialkit.DialClass(err, valkeysegment.ErrUnavailable), err),
			)
		}

		return client, nil
	}
}

// knownSentinel marks the plain sentinels of the client that a failed dial can end with, so that the check line tells
// their fixed text: a client that is closing, or that has no address left.
func knownSentinel(err error) error {
	if errors.Is(err, valkey.ErrClosing) || errors.Is(err, valkey.ErrNoAddr) {
		return fmt.Errorf("client: %w", connectcheck.Fixed(err))
	}

	return err
}

// refusedLogin reports whether the error of the server is a refusal of the login.
func refusedLogin(text string) bool {
	return strings.HasPrefix(text, "NOAUTH") || strings.HasPrefix(text, "WRONGPASS") ||
		strings.HasPrefix(text, "NOPERM")
}

// valkeyTracing are the options of the client of valkeyotel: the tracer provider and the meter provider of the relay.
// The library records a client span for each command (its name is the command, never an argument) and for each
// connection it dials, and its own metrics; it does not record the statement unless an option asks for it, and none
// does. Without a meter provider the metrics go to a provider that records nothing, never to a global one.
func valkeyTracing(providers tracing.Providers) []valkeyotel.Option {
	meter := providers.MeterProvider
	if meter == nil {
		meter = noop.NewMeterProvider()
	}

	return []valkeyotel.Option{
		valkeyotel.WithTracerProvider(providers.TracerProvider),
		valkeyotel.WithMeterProvider(meter),
	}
}

// Bind implements [segmentstore.Handle].
func (h *valkeyHandle) Bind(
	defs []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	segs := make(map[string]valkeysegment.SegmentOptions, len(defs))
	maxID := 0

	for _, def := range defs {
		maxID = max(maxID, def.MaxIDBytes)
		segs[def.Name] = valkeysegment.SegmentOptions{
			Layout:     def.Layout,
			Key:        def.Key,
			VersionKey: def.VersionKey, MetaVersion: def.MetaVersion,
			MissingKey: def.Missing,
			Snapshot:   def.Mode.Effective() == segment.ModeSnapshot,
		}
	}

	prov, err := valkeysegment.New(h.client, &valkeysegment.Options{
		Segments: segs, KeyPrefix: h.prefix, Timeout: h.timeout,
		Atomic: h.atomic, Tracing: h.tracing, ConnectTimeout: h.connect, Reconnects: h.reconnects, Logger: h.logger,
		MaxIDBytes: maxID,
	})
	if err != nil {
		return nil, fmt.Errorf("valkey provider: %w", err)
	}

	h.mu.Lock()

	alreadyClosed := h.closed
	if !alreadyClosed {
		h.providers = slices.DeleteFunc(h.providers, func(wp weak.Pointer[valkeysegment.Provider]) bool {
			return wp.Value() == nil
		})
		h.providers = append(h.providers, weak.Make(prov))
	}

	h.mu.Unlock()

	if alreadyClosed {
		//nolint:errcheck // best-effort shutdown of provider bound after handle close
		_ = prov.Shutdown(context.Background())
	}

	return &segmentruntime.Binding{Provider: prov, Versioner: prov, Source: prov, Sizer: prov, Meta: prov}, nil
}

// Close implements [segmentstore.Handle].
func (h *valkeyHandle) Close() error {
	h.mu.Lock()
	h.closed = true
	providers := h.providers
	h.providers = nil
	h.mu.Unlock()

	h.client.Close()

	for _, wp := range providers {
		if prov := wp.Value(); prov != nil {
			//nolint:errcheck // best-effort shutdown during handle close
			_ = prov.Shutdown(context.Background())
		}
	}

	return nil
}

// initClass tells a command that the user may not run (a probe of Init the server answered with an error) from the
// other failures of Init.
func initClass(err error) connectcheck.Class {
	if errors.Is(err, valkeysegment.ErrServer) {
		if code, ok := errors.AsType[valkeysegment.ReplyError](err); ok {
			return connectcheck.OfReplyCode(string(code))
		}

		return connectcheck.ClassOther
	}

	return connectcheck.ClassOf(err)
}

// endpointAddresses are the addresses that a check tells: the sentinels when the connection finds its master through
// them (it has no addresses of its own then), else the nodes.
func endpointAddresses(sentinels, nodes []string) []string {
	if len(sentinels) > 0 {
		return sentinels
	}

	return nodes
}

// wrap returns a dial function that does what the client does (the function given, else a plain or TLS dial of the
// options) and notes the first error.
func (f *firstDialError) wrap(
	next func(context.Context, string, *net.Dialer, *tls.Config) (net.Conn, error),
) func(context.Context, string, *net.Dialer, *tls.Config) (net.Conn, error) {
	return func(ctx context.Context, dst string, dialer *net.Dialer, cfg *tls.Config) (net.Conn, error) {
		var (
			conn net.Conn
			err  error
		)

		switch {
		case next != nil:
			conn, err = next(ctx, dst, dialer, cfg)
		case cfg != nil:
			conn, err = (&tls.Dialer{NetDialer: dialer, Config: cfg}).DialContext(ctx, "tcp", dst)
		default:
			conn, err = dialer.DialContext(ctx, "tcp", dst)
		}

		if err != nil {
			f.err.CompareAndSwap(nil, &err)

			return nil, fmt.Errorf("valkey dial: %w", err)
		}

		return conn, nil
	}
}

// prefer is the first dial error when there is one, else err: a refused dial says refused, whatever the client returns
// after it.
func (f *firstDialError) prefer(err error) error {
	if _, replied := errors.AsType[*valkey.ValkeyError](err); replied {
		return err // the server answered: a login or a command it refused
	}

	if first := f.err.Load(); first != nil {
		return *first
	}

	return err
}
