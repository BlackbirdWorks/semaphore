// Package redisdial is the go-redis adapter of the segment store port: the [segmentstore.Kind] of the connections of
// type redis. It is the only place of the relay that builds a go-redis client for the segments, with its tracing hook.
package redisdial

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/extra/redisotel/v9"
	"github.com/redis/go-redis/v9"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/dialkit"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
	"github.com/blackbirdworks/semaphore/pkgs/secret"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// The connection lifetime of a sentinel connection. go-redis follows a failover by the +switch-master message of the
// sentinels only: it checks no role when it connects. A connection that outlives a missed message would stay on a
// demoted master, so every connection is closed at this age and the next one asks the sentinels for the master again
// (every dial of the failover client does). The client section may set connMaxLifetime, up to the maximum.
const (
	sentinelLifetime    = 30 * time.Second
	sentinelLifetimeMax = 5 * time.Minute
)

// The limits of the ranges of the client section: the sizes of the library that it allocates up front, in bytes and
// connections, and the spans of time. A connection holds a read and a write buffer, so the most buffer memory that
// the ranges allow for MaxIdleConns and MaxActiveConns is 256 connections times two buffers of 1 MiB: 512 MiB.
const (
	protocolMin      = 2
	protocolMax      = 3
	dialerRetriesMax = 10
	bufferMin        = 1 << 10
	bufferMax        = 1 << 20
	smallPoolMax     = 64
	idleMax          = 64
	connsMax         = 256
	redirectsMax     = 100
	failingMax       = 3600
	milli            = int64(time.Millisecond)
	second           = int64(time.Second)
	minute           = int64(time.Minute)
	hour             = int64(time.Hour)
	day              = 24 * hour
)

// The reasons that a key of the client section is refused. A client section tunes a connection: it never changes where
// the connection goes, how it logs in, the topology mode, or which node answers a read.
const (
	reasonSecret   = "a secret is never written inline: use password (a secret reference)"
	reasonReplicas = "replica reads can deliver an older flag state, and the relay keeps the newest state"
	reasonTopology = "the client section never changes where the connection goes or the topology mode: use addresses"
	reasonSentinel = "the master and the sentinels change where the connection goes and carry credentials: use sentinel"
	reasonCache    = "a client-side cache can serve a value older than the server state, and the relay keeps the newest"
	reasonSizes    = "its sizes are not bounded for the relay: use the typed settings and the other keys of the section"
)

var _ segmentstore.Kind = Kind{}

// Kind is the [segmentstore.Kind] of the connections of type redis.
type Kind struct{}

// redisHandle is a go-redis client shared by every generation.
type redisHandle struct {
	client  *redissegment.Universal
	atomic  *bool
	prefix  string
	timeout time.Duration
	script  bool
}

// Passwords are the resolved passwords of a connection.
type Passwords struct {
	// Password is the password of the server: empty when the connection names none.
	Password secret.Secret
	// Sentinel is the password of the sentinels: empty when the connection names none.
	Sentinel secret.Secret
}

// passwordError is the failure to read the password of a setting. It names the setting and wraps the cause, and
// reads "<setting>: <cause>".
type passwordError struct {
	err     error
	setting string
}

// Client is the go-redis client of a connection.
type Client struct {
	*redissegment.Universal
}

// New returns the Kind of the redis connections: the line that registers it in the relay.
func New() Kind { return Kind{} }

// Type implements [segmentstore.Kind].
func (Kind) Type() string { return bootstrap.TypeRedis }

// Capabilities implements [segmentstore.Kind].
func (Kind) Capabilities() segment.StoreCapabilities { return redissegment.Capabilities() }

// Plan implements [segmentstore.Kind]: the dialer of the connection, bounded by timeouts.connect
// ([dialkit.DefaultDialBound] when unset) plus, for the probe that follows the dial, timeouts.read
// ([dialkit.DefaultReadBound] when unset).
func (Kind) Plan(conn *bootstrap.Connection, env *segmentstore.Env) segmentstore.Plan {
	cfg := conn.Redis
	if cfg == nil {
		return segmentstore.Plan{}
	}

	connect, read := dialkit.DefaultDialBound, dialkit.DefaultReadBound

	if t := cfg.Timeouts; t != nil {
		connect, read = dialkit.Bound(t.Connect, connect), dialkit.Bound(t.Read, read)
	}

	return segmentstore.Plan{
		Dial:        dial(cfg, env.Secrets, env.Tracing),
		DialBound:   connect + read,
		LookupBound: dialkit.LookupTimeout(cfg.LookupTimeout),
		Endpoint:    connectcheck.Join(endpointAddresses(cfg.Sentinel.Addresses, cfg.Addresses)),
		InitClass:   initClass,
	}
}

// ResolvePasswords reads the passwords that the connection names (an unset one is empty). A secret that the
// connection names but that reads as nothing or only white space is an error that names the setting and carries
// nothing of the value: it must never become a login without a password. The usage exporter hashes the result into its
// identity, and the sentinel connections log in with it. Every other connection of a client reads the server password
// again (see [NewClient]).
func ResolvePasswords(conn *bootstrap.RedisConnection, secrets bootstrap.LoadOptions) (Passwords, error) {
	password, err := resolveSecret(conn.Password, "password", secrets)
	if err != nil {
		return Passwords{}, err
	}

	sentinel, err := resolveSecret(conn.Sentinel.Password, "sentinel.password", secrets)
	if err != nil {
		return Passwords{}, err
	}

	return Passwords{Password: password, Sentinel: sentinel}, nil
}

func (e *passwordError) Error() string { return e.setting + ": " + e.err.Error() }

func (e *passwordError) Unwrap() error { return e.err }

func resolveSecret(
	ref bootstrap.Secret, setting string, secrets bootstrap.LoadOptions,
) (secret.Secret, error) {
	if !ref.IsSet() {
		return secret.Secret{}, nil
	}

	value, err := ref.Resolve(secrets)
	if err != nil {
		return secret.Secret{}, &passwordError{setting: setting, err: err}
	}

	if strings.TrimSpace(value.Reveal()) == "" {
		return secret.Secret{}, &passwordError{
			setting: setting,
			err:     fmt.Errorf("%w: the value is empty", bootstrap.ErrSecretUnresolved),
		}
	}

	return value, nil
}

// Options is the go-redis option of a connection: the addresses, the credentials, TLS and the timeouts, then the keys
// of its client section (strict, typed, see [optyaml.Decode]). The relay
// and the segment tool of the CLI dial with it. It reads the passwords itself.
func Options(conn *bootstrap.RedisConnection, secrets bootstrap.LoadOptions) (*redis.UniversalOptions, error) {
	passwords, err := ResolvePasswords(conn, secrets)
	if err != nil {
		return nil, err
	}

	var tlsCfg *tls.Config

	if dialkit.TLSEnabled(conn.TLS) {
		tlsCfg, err = dialkit.TLSConfig(conn.TLS, secrets)
		if err != nil {
			return nil, fmt.Errorf("tls.caBundleFile: %w", err)
		}
	}

	opts := &redis.UniversalOptions{
		Addrs: conn.Addresses, DB: conn.DB, Username: conn.Username, Password: passwords.Password.Reveal(),
		TLSConfig: tlsCfg, IsClusterMode: conn.Cluster, ContextTimeoutEnabled: true,
	}
	if conn.Sentinel.IsSet() {
		applySentinel(opts, &conn.Sentinel, passwords.Sentinel)
	}

	if conn.MaxRetries != nil {
		opts.MaxRetries = *conn.MaxRetries
	}

	if conn.PoolSize != nil {
		opts.PoolSize = *conn.PoolSize
	}

	if t := conn.Timeouts; t != nil {
		opts.DialTimeout, opts.ReadTimeout, opts.WriteTimeout = dialkit.Duration(t.Connect), dialkit.Duration(t.Read),
			dialkit.Duration(t.Write)
	}

	err = applyClient(opts, conn)
	if err != nil {
		return nil, err
	}

	return opts, nil
}

// applyClient sets the keys of the client section, the options that no setting of the connection covers (those are
// refused), and the bounds of a sentinel connection.
func applyClient(opts *redis.UniversalOptions, conn *bootstrap.RedisConnection) error {
	err := optyaml.Decode(opts, conn.Client, ClientPolicy())
	if err != nil {
		return fmt.Errorf("redis client: %w", err)
	}

	if conn.Sentinel.IsSet() {
		return boundSentinelLifetime(opts)
	}

	return nil
}

// CheckClient checks the client section of a connection as [Options] does, and nothing else: no secret is resolved,
// no file is read and no client is made. It is for the check of a file before the relay starts.
func CheckClient(conn *bootstrap.RedisConnection) error {
	return applyClient(&redis.UniversalOptions{}, conn)
}

// applySentinel makes the options those of a failover client: go-redis asks the sentinels for the master, follows a
// failover and reads and writes the master only (the replica and routing options stay off, and the client section
// cannot turn them on). The sentinels and the master share the TLS setting.
func applySentinel(
	opts *redis.UniversalOptions, sentinel *bootstrap.StoreSentinel, password secret.Secret,
) {
	opts.Addrs, opts.MasterName = sentinel.Addresses, sentinel.MasterName
	opts.SentinelUsername, opts.SentinelPassword = sentinel.Username, password.Reveal()
}

// boundSentinelLifetime sets the default lifetime of the connections of a sentinel connection, and refuses a longer
// one from the client section. go-redis closes a connection at the lifetime plus or minus a random jitter, so the
// bound is on the lifetime plus the jitter: the oldest connection that can serve a read is that old.
func boundSentinelLifetime(opts *redis.UniversalOptions) error {
	if opts.ConnMaxLifetime == 0 {
		opts.ConnMaxLifetime = sentinelLifetime
	}

	switch {
	case opts.ConnMaxLifetime > sentinelLifetimeMax:
		return fmt.Errorf("redis client: client.connMaxLifetime: %w: expected at most %s with sentinel, so that a "+
			"missed failover message cannot keep a connection on a demoted master", optyaml.ErrSetting, sentinelLifetimeMax)
	case opts.ConnMaxLifetime+max(opts.ConnMaxLifetimeJitter, 0) > sentinelLifetimeMax:
		return fmt.Errorf("redis client: client.connMaxLifetimeJitter: %w: the lifetime plus the jitter is at most %s "+
			"with sentinel, so that a missed failover message cannot keep a connection on a demoted master",
			optyaml.ErrSetting, sentinelLifetimeMax)
	}

	return nil
}

// ClientPolicy classifies the fields of [redis.UniversalOptions] for the client section of a connection: the ones the
// connection has a setting of its own for, the credentials, the ones that change where or how the client connects or
// which node answers a read, and every size that the library allocates get a refusal or a range. A test walks the
// struct and fails when a field with a credential-like name is in neither list, or a numeric field has no range.
func ClientPolicy() optyaml.Policy {
	const (
		kb     = 1 << 10
		mb     = 1 << 20
		sec    = int64(time.Second)
		hr     = int64(time.Hour)
		ms     = int64(time.Millisecond)
		minute = int64(time.Minute)
	)

	refused := map[string]string{
		"Addrs":                        "use addresses",
		"DB":                           "use db",
		"IsClusterMode":                "use cluster",
		"Username":                     "use username",
		"Password":                     reasonSecret,
		"CredentialsProvider":          reasonSecret,
		"CredentialsProviderContext":   reasonSecret,
		"StreamingCredentialsProvider": reasonSecret,
		"SentinelUsername":             reasonSentinel,
		"SentinelPassword":             reasonSentinel,
		"MasterName":                   reasonSentinel,
		"MaintNotificationsConfig":     "the server could hand the client another endpoint: " + reasonTopology,
		"TLSConfig":                    "use tls",
		"MaxRetries":                   "use maxRetries",
		"PoolSize":                     "use poolSize",
		"DialTimeout":                  "use timeouts.connect",
		"ReadTimeout":                  "use timeouts.read",
		"WriteTimeout":                 "use timeouts.write",
		"ContextTimeoutEnabled":        "fixed by the relay: a lookup ends at its timeout",
		"ReadOnly":                     reasonReplicas,
		"RouteByLatency":               reasonReplicas,
		"RouteRandomly":                reasonReplicas,
		"RouteByLatencyTolerance":      reasonReplicas,
		"AutoPipelineOptions":          reasonSizes,
		"CommandMetadata":              reasonSizes,
	}

	for _, name := range []string{
		"ClientSideCache", "ClientSideCacheConfig", "ClientSideCacheTrackingMode", "ClientSideCacheable",
		"ClientSideCacheStrategy", "ClientSideCacheRefreshOnInvalidate", "ClientSideCacheCoalesceMisses",
		"ClientSideCacheInvalidationBatchWindow",
	} {
		refused[name] = reasonCache
	}

	return optyaml.Policy{
		Refused: refused,
		ReviewedSafe: map[string]string{
			"AuthEmptyPassword":         "a flag that sends AUTH with an empty password: holds no secret",
			"SentinelAuthEmptyPassword": "a flag that sends AUTH with an empty password: holds no secret",
		},
		Bounds: map[string]optyaml.Range{
			"Protocol":                    {Min: protocolMin, Max: protocolMax},
			"MinRetryBackoff":             {Min: milli, Max: minute},
			"MaxRetryBackoff":             {Min: milli, Max: minute},
			"DialerRetries":               {Min: 0, Max: dialerRetriesMax},
			"DialerRetryTimeout":          {Min: milli, Max: minute},
			"ReadBufferSize":              {Min: bufferMin, Max: bufferMax},
			"WriteBufferSize":             {Min: bufferMin, Max: bufferMax},
			"PipelineReadBufferSize":      {Min: bufferMin, Max: bufferMax},
			"PipelineWriteBufferSize":     {Min: bufferMin, Max: bufferMax},
			"PipelinePoolSize":            {Min: 1, Max: smallPoolMax},
			"PipelineMinIdleConns":        {Min: 0, Max: idleMax},
			"MaxConcurrentDials":          {Min: 1, Max: smallPoolMax},
			"PoolTimeout":                 {Min: milli, Max: minute},
			"MinIdleConns":                {Min: 0, Max: idleMax},
			"MaxIdleConns":                {Min: 0, Max: connsMax},
			"MaxActiveConns":              {Min: 0, Max: connsMax},
			"ConnMaxIdleTime":             {Min: second, Max: day},
			"ConnMaxLifetime":             {Min: second, Max: day},
			"ConnMaxLifetimeJitter":       {Min: 0, Max: hour},
			"ConnMaxLifetimeReapInterval": {Min: second, Max: hour},
			"MaxRedirects":                {Min: 0, Max: redirectsMax},
			"FailingTimeoutSeconds":       {Min: 1, Max: failingMax},
		},
	}
}

func dial(
	conn *bootstrap.RedisConnection, secrets bootstrap.LoadOptions, providers tracing.Providers,
) segmentstore.Dialer {
	return func(ctx context.Context) (segmentstore.Handle, error) {
		// go-redis connects on the first command, so one probe tells a store that cannot be reached (the connection is
		// an error and the loop dials again) from one that can: a store that nothing contacted must not read healthy.
		client, err := NewClient(conn, secrets, providers)
		if err != nil {
			return nil, err
		}

		err = client.Ping(ctx).Err()
		if err != nil && (!serverReplied(err) || conn.Sentinel.IsSet() && joinedFailure(err)) {
			//nolint:errcheck // best-effort close during teardown or error rollback
			_ = client.Close()

			_, secretErr := ResolvePasswords(conn, secrets)
			if secretErr != nil {
				setting := "password"
				if failed, ok := errors.AsType[*passwordError](secretErr); ok {
					setting = failed.setting
				}

				// Keep only the setting name so file paths or resolver text never reach logs.
				return nil, fmt.Errorf("probe the redis store: %s: %w", setting, bootstrap.ErrSecretUnresolved)
			}

			return nil, dialError(err)
		}

		return &redisHandle{
			client:  client.Universal,
			prefix:  conn.KeyPrefix,
			atomic:  conn.Atomic,
			script:  conn.Script,
			timeout: dialkit.LookupTimeout(conn.LookupTimeout),
		}, nil
	}
}

// dialError reduces the error of a failed probe to its class: the sentinel of an unavailable store, and a TLS failure
// that the typed errors identify (a certificate that was not verified, a plain-text peer, an alert) keeps that class
// for the connection check. go-redis wraps the dial error with %w, so the typed error is found through its pool error.
func dialError(err error) error {
	sentinel := dialkit.DialClass(err, redissegment.ErrUnavailable)
	if connectcheck.Classify(err) == connectcheck.ClassTLS {
		return fmt.Errorf("probe the redis store: %w", connectcheck.Wrap(sentinel, connectcheck.ClassTLS))
	}

	return fmt.Errorf("probe the redis store: %w", sentinel)
}

// NewClient builds the go-redis client of a connection, with the tracing hook when the providers are enabled. It
// sends nothing: go-redis connects on the first command. The segment store and the flag source read the one setting
// of a connection through it, so a connection that serves both is dialled the same way. The caller closes the client.
// Every connection of the client reads the password secret when it is made, so a rotated file is picked up when the
// client reconnects, as the valkey client does; with sentinels the passwords stay as they were read when the client was
// made. A secret that cannot be read fails the login with the setting name only.
func NewClient(
	conn *bootstrap.RedisConnection, secrets bootstrap.LoadOptions, providers tracing.Providers,
) (*Client, error) {
	opts, err := Options(conn, secrets)
	if err != nil {
		return nil, err
	}

	if conn.Password.IsSet() && !conn.Sentinel.IsSet() {
		// go-redis calls the function for every connection it opens, so a reconnect reads the secret again and picks
		// up a rotated password. With sentinels it is not set: the library hands the same function to the connections
		// to the sentinels, which log in with another password, so there the passwords stay as they were read.
		opts.Password = ""
		opts.CredentialsProviderContext = func(context.Context) (string, string, error) {
			fresh, freshErr := resolveSecret(conn.Password, "password", secrets)
			if freshErr != nil {
				// only the setting: the text of the resolver names the file or the variable
				return "", "", fmt.Errorf("password: %w", bootstrap.ErrSecretUnresolved)
			}

			return conn.Username, fresh.Reveal(), nil
		}
	}

	return instrument(opts, providers)
}

func instrument(opts *redis.UniversalOptions, providers tracing.Providers) (*Client, error) {
	client := &Client{Universal: redissegment.NewUniversal(opts)}

	if providers.Enabled() {
		err := redisotel.InstrumentTracing(client.UniversalClient, redisTracing(providers)...)
		if err != nil {
			//nolint:errcheck // best-effort close during teardown or error rollback
			_ = client.Close()

			return nil, fmt.Errorf("instrument the redis client: %w", err)
		}
	}

	return client, nil
}

// Cluster is the same client as a cluster client, nil for a single server: what scans every master of a cluster.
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
	_, ok := errors.AsType[redis.Error](err)

	return ok
}

// joinedFailure reports whether err gathers the failures of several attempts. go-redis joins the answers of every
// sentinel into one error when it cannot find the master (a wrong sentinel login or master name among them, which are
// replies of a server), so such an error is a store that cannot be reached, never the reply of a data node.
func joinedFailure(err error) bool {
	_, ok := errors.AsType[interface {
		error
		Unwrap() []error
	}](err)

	return ok
}

// Bind implements [segmentstore.Handle].
func (h *redisHandle) Bind(
	defs []segmentruntime.BoundDefinition,
) (*segmentruntime.Binding, error) {
	segs := make(map[string]redissegment.SegmentOptions, len(defs))
	maxID := 0

	for _, def := range defs {
		maxID = max(maxID, def.MaxIDBytes)
		segs[def.Name] = redissegment.SegmentOptions{
			Layout: def.Layout, Key: def.Key, VersionKey: def.VersionKey,
			MissingKey: def.Missing,
			Snapshot:   def.Mode.Effective() == segment.ModeSnapshot,
		}
	}

	opts := &redissegment.Options{
		Segments:  segs,
		KeyPrefix: h.prefix,
		Atomic:    h.atomic,
		Script:    h.script,
		Timeout:   h.timeout,

		MaxIDBytes: maxID,
	}
	h.client.Describe(opts)

	prov, err := redissegment.New(h.client, opts)
	if err != nil {
		return nil, fmt.Errorf("redis provider: %w", err)
	}

	return &segmentruntime.Binding{Provider: prov, Versioner: prov, Source: prov}, nil
}

// Close implements [segmentstore.Handle].
func (h *redisHandle) Close() error {
	err := h.client.Close()
	if err != nil {
		return fmt.Errorf("close the redis client: %w", err)
	}

	return nil
}

// initClass tells a command that the user may not run (a probe of Init the server answered with an error) from the
// other failures of Init.
func initClass(err error) connectcheck.Class {
	if errors.Is(err, redissegment.ErrServer) {
		if code, ok := errors.AsType[redissegment.ReplyError](err); ok {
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
