package postgresstore

import (
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/blackbirdworks/semaphore/internal/errlog"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/pkgs/cloudtimeout"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/storename"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	// KeySuffix ends the key of a flag set: the table is the key without it.
	KeySuffix = ".json"

	// componentPostgres is the value of the component attribute of the lines of the store.
	componentPostgres = "postgresstore"

	// The default column names, the ones GO Feature Flag uses.
	defaultFlagName = "flag_name"
	defaultFlagset  = "flagset"
	defaultConfig   = "config"

	appName = "semaphore"
	// maxConns bounds the connections of the pool: a poll holds one only while its query runs.
	maxConns = 4
)

// The causes of a refused setting or key. None of them holds a host, a name or a credential.
var (
	// ErrURI is the cause of a URI that the driver cannot parse. The cause of the driver is dropped: it may quote a
	// part of the URI.
	ErrURI = fmt.Errorf("%w: the URI cannot be parsed", objectstore.ErrInvalidConfig)
	// ErrTLS is the cause of a TLS setting that cannot be used (a CA bundle that holds no certificate).
	ErrTLS = fmt.Errorf("%w: the TLS setting cannot be used", objectstore.ErrInvalidConfig)
	// ErrClient is the cause of a pool that the driver cannot build from the setting.
	ErrClient = fmt.Errorf("%w: the PostgreSQL pool cannot be built", objectstore.ErrInvalidConfig)
	// ErrKeyRefused is the cause of a key that is no table name followed by ".json".
	ErrKeyRefused = errors.New("objectstore: the key is no table name with the .json suffix")
	// ErrAccessRefused is the cause of an answer that refuses the login or the permission (an authentication error, or
	// "permission denied").
	ErrAccessRefused = errors.New("objectstore: PostgreSQL access refused")
	// ErrColumn is the cause of an answer that says a column of the setting is not in the table.
	ErrColumn = errors.New("objectstore: PostgreSQL table has no such column")
	// ErrUnavailable is the cause of every other failure of the database: no server, a lost connection, a statement
	// error. The driver error is dropped: it names the host and the user.
	ErrUnavailable = errors.New("objectstore: PostgreSQL is not available")
)

var _ objectstore.ObjectStore = (*Store)(nil)

// Columns are the names of the columns of the tables. An empty name is the default of GO Feature Flag.
type Columns struct {
	// FlagName holds the name of the flag; the default is flag_name.
	FlagName string
	// Flagset holds the flag set of the row; the default is flagset. It is read only for a key with a flag set.
	Flagset string
	// Config holds the JSON definition of the flag; the default is config.
	Config string
}

// Config is the setting of a [Store].
type Config struct {
	// Tracing are the OpenTelemetry providers of the store: with them enabled every query and connection has a client
	// span, from the stock instrumentation of the driver (otelpgx). The span carries the server address and port and the
	// database; never the statement, a parameter or a row, and never the URI. The zero value instruments nothing.
	Tracing tracing.Providers
	// Logger receives the one line about rows that are not flags. Nil discards it.
	Logger *slog.Logger
	// Client is the client section of the connection, see [ClientSettings]. It is applied after the URI, the TLS
	// setting and the pool size of the store, and before the tracer, which no key reaches.
	Client map[string]any
	// URI is the connection string. It holds the user and the password, and is never printed.
	URI storekit.Secret
	// Columns are the column names of the tables.
	Columns Columns
	// CABundlePEM are the certificate authorities that sign the server, instead of the system roots. It turns TLS on
	// and verifies the name of the server.
	CABundlePEM []byte
	// Timing sets the overlap, the backstop interval and the elapsed source of the sets; zero values keep the defaults of
	// [deltaset], except the backstop, which is ten minutes here. The mode is not the caller's: the store always runs
	// its sets in [deltaset.CountMode]. It is exported so that black-box tests can set short intervals and an elapsed
	// source of their own; the relay sets none, as with the option of the DynamoDB store.
	Timing deltaset.Config
	// MinTLSVersion is the lowest TLS version of a TLS connection; zero means TLS 1.2.
	MinTLSVersion uint16
	// RequestTimeout bounds one Get from the request to the last row. Zero means [cloudtimeout.Default].
	RequestTimeout time.Duration
}

// Store is an [objectstore.ObjectStore] on the tables of one PostgreSQL database. A key is the name of a table and
// ".json" (flags.json reads the table flags, app.flags.json the table flags of the schema app), and the store answers
// with one JSON document, the flag file, built from every row of the table. See [Store.Get] for the rules.
//
// The store reads a table in full on the first pass and then only the rows changed since (see [Store.Get]) when the
// table has the column [UpdatedColumn] and its trigger; it keeps the state in memory and starts no goroutine.
type Store struct {
	pool    *pgxpool.Pool
	logger  *slog.Logger
	group   *deltaset.Group
	elapsed func() time.Duration
	caps    map[string]entry
	// clocks is the clock of the server at the last read of each file, in milliseconds.
	clocks map[string]int64
	// cache is the last flag file built for each file; unreadable are the flag names of each file whose config cannot be
	// read, with the update time they were found at.
	cache      map[string]assembled
	unreadable map[string]map[string]int64
	// suspect are the files whose update times were found not to be kept current, with the elapsed mark of the last
	// full read that showed it; wasReady tells whether the last pass of a file read with the update column.
	suspect  map[string]time.Duration
	wasReady map[string]bool
	// duplicates are the files in which a flag name has several rows: they are read in full at every pass.
	duplicates map[string]bool
	leftOut    storekit.LeftOut
	broken     storekit.LeftOut
	columns    Columns
	closing    ctxwait.Group
	timeout    time.Duration
	backstop   time.Duration
	// overlap is the overlap of the deltas in milliseconds.
	overlap int64
	mu      sync.Mutex
}

// assembled is the last flag file the store built for a file, and the set it was built from: a body is reused only for
// that set, so that a pass of a state that [Store.Retain] dropped never answers for the state that replaced it.
type assembled struct {
	owner *deltaset.Set
	etag  string
	body  []byte
}

// withDefaults fills the empty names.
func (c Columns) withDefaults() Columns {
	return Columns{
		FlagName: cmp.Or(c.FlagName, defaultFlagName), Flagset: cmp.Or(c.Flagset, defaultFlagset),
		Config: cmp.Or(c.Config, defaultConfig),
	}
}

// valid reports whether every name is an identifier that the store accepts.
func (c Columns) valid() bool {
	return storename.ValidPostgresIdentifier(c.FlagName) && storename.ValidPostgresIdentifier(c.Flagset) &&
		storename.ValidPostgresIdentifier(c.Config)
}

// New checks the setting and returns the store. The pool opens no connection before the first Get. ctx is for the start
// of the pool only: the reads take their own.
func New(ctx context.Context, cfg *Config) (*Store, error) {
	columns := cfg.Columns.withDefaults()

	switch {
	case !columns.valid():
		return nil, fmt.Errorf("%w: a column is not a valid PostgreSQL name", objectstore.ErrInvalidConfig)
	case cfg.RequestTimeout < 0 || cfg.RequestTimeout > storekit.MaxCloudRequestTimeout:
		return nil, fmt.Errorf("%w: the request timeout is out of bounds", objectstore.ErrInvalidConfig)
	}

	timeout := cfg.RequestTimeout
	if timeout == 0 {
		timeout = cloudtimeout.Default
	}

	timing := cfg.Timing
	timing.Mode = deltaset.CountMode
	timing.BackstopEvery = cmp.Or(timing.BackstopEvery, defaultBackstop)

	group, err := deltaset.NewGroup(timing)
	if err != nil {
		return nil, fmt.Errorf("postgresstore: %w", err)
	}

	pool, err := NewPool(ctx, cfg)
	if err != nil {
		return nil, err
	}

	timing = timing.WithDefaults()

	return &Store{
		pool:       pool,
		group:      group,
		elapsed:    timing.Elapsed,
		backstop:   timing.BackstopEvery,
		caps:       map[string]entry{},
		suspect:    map[string]time.Duration{},
		wasReady:   map[string]bool{},
		clocks:     map[string]int64{},
		overlap:    timing.Overlap.Milliseconds(),
		cache:      map[string]assembled{},
		duplicates: map[string]bool{},
		unreadable: map[string]map[string]int64{},
		columns:    columns,
		timeout:    timeout,
		logger:     logctx.Component(nilguard.LoggerOrDiscard(cfg.Logger), componentPostgres),
	}, nil
}

// NewPool checks the connection setting of cfg (the URI, the TLS setting, the client section and the tracing; the
// columns and the request timeout are not read) and returns the pool of the driver, set up as the store sets it up. The
// pool opens no connection before its first use, unless the client section sets minConns or minIdleConns above zero:
// then the driver opens that many connections in the background at once. It is how a writer of another kind, such as
// the usage exporter, gets a pool that is traced and limited the same way. The caller closes the pool.
func NewPool(ctx context.Context, cfg *Config) (*pgxpool.Pool, error) {
	if cfg.URI.IsZero() {
		return nil, fmt.Errorf("%w: the URI is required", objectstore.ErrInvalidConfig)
	}

	poolCfg, err := cfg.poolConfig()
	if err != nil {
		return nil, err
	}

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, ErrClient
	}

	return pool, nil
}

// poolConfig is the setting of the driver. The driver does not retry: the reader owns the retries and their budget, so
// one Get is one statement. The statements are sent in the extended protocol without a prepared statement, so that a
// connection pooler in front of the server can serve them.
func (c *Config) poolConfig() (*pgxpool.Config, error) {
	poolCfg, err := pgxpool.ParseConfig(c.URI.Reveal())
	if err != nil {
		return nil, ErrURI
	}

	// the pool sizes of the URI (pool_max_conns, pool_min_conns) stand; the client section is applied over them. The
	// driver of the pool takes both out of the parameters it parses, so the connection parser tells whether the URI set
	// them, in either form and whatever the blanks or the quotes.
	parsed, err := pgconn.ParseConfig(c.URI.Reveal())
	if err != nil {
		return nil, ErrURI
	}

	if _, set := parsed.RuntimeParams["pool_max_conns"]; !set {
		poolCfg.MaxConns = maxConns
	}

	if _, set := parsed.RuntimeParams["pool_min_conns"]; !set {
		poolCfg.MinConns = 0
	}

	conn := poolCfg.ConnConfig
	conn.DefaultQueryExecMode = pgx.QueryExecModeExec

	if conn.RuntimeParams == nil {
		conn.RuntimeParams = map[string]string{}
	}

	if conn.RuntimeParams["application_name"] == "" {
		conn.RuntimeParams["application_name"] = appName
	}

	err = c.applyTLS(conn)
	if err != nil {
		return nil, err
	}

	err = ApplyClient(poolCfg, c.Client)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", objectstore.ErrInvalidConfig, err)
	}

	// the sizes are checked as they stand after the client section: its values win over the URI
	if poolCfg.MinConns < 0 || poolCfg.MinConns > poolCfg.MaxConns || poolCfg.MaxConns > poolMax {
		return nil, fmt.Errorf("%w: the pool sizes are not between 0 and %d, or the minimum is over the maximum",
			objectstore.ErrInvalidConfig, poolMax)
	}

	if c.Tracing.Enabled() {
		conn.Tracer = newTracer(c.Tracing, conn)
	}

	return poolCfg, nil
}

// applyTLS sets the lowest TLS version on every TLS setting of the URI. A CA bundle replaces them: TLS is on, the
// bundle signs the server, the name of each host is checked, and a connection without TLS is not tried.
func (c *Config) applyTLS(conn *pgx.ConnConfig) error {
	minVersion := max(c.MinTLSVersion, tls.VersionTLS12)

	if len(c.CABundlePEM) == 0 {
		for _, setting := range append([]*tls.Config{conn.TLSConfig}, fallbackTLS(conn)...) {
			if setting != nil {
				setting.MinVersion = max(setting.MinVersion, minVersion)
			}
		}

		return nil
	}

	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(c.CABundlePEM) {
		return ErrTLS
	}

	verified := func(host string) *tls.Config {
		return &tls.Config{RootCAs: roots, ServerName: host, MinVersion: minVersion}
	}

	conn.TLSConfig = verified(conn.Host)

	kept := conn.Fallbacks[:0]

	for _, fallback := range conn.Fallbacks {
		if fallback.TLSConfig != nil {
			fallback.TLSConfig = verified(fallback.Host)
			kept = append(kept, fallback)
		}
	}

	conn.Fallbacks = kept

	return nil
}

func fallbackTLS(conn *pgx.ConnConfig) []*tls.Config {
	out := make([]*tls.Config, 0, len(conn.Fallbacks))
	for _, fallback := range conn.Fallbacks {
		out = append(out, fallback.TLSConfig)
	}

	return out
}

// Format implements [fmt.Formatter]: every verb prints the name of the type and nothing of the setting.
func (*Store) Format(f fmt.State, _ rune) {
	errlog.Debug(context.Background(), "Write", errlog.Err(f.Write([]byte("PostgresStore"))))
}

// Close closes the pool: the connections are closed, and its background check stops. The pool waits for the
// connections that are in use to come back, which the end of their requests does; when ctx ends first Close stops
// waiting and the pool finishes closing by itself, in the goroutine that Close started for it.
func (s *Store) Close(ctx context.Context) error {
	// the goroutine that closes the pool belongs to the store: a later Close, or the same one again, waits for it
	s.closing.Go(s.pool.Close)

	err := s.closing.Wait(ctx)
	if err != nil {
		return fmt.Errorf("close the postgres pool: %w", err)
	}

	return nil
}

// CloseIdleConnections does nothing: the pool owns its connections and closes the idle ones by itself.
func (*Store) CloseIdleConnections() {}

// query is the one statement of a read. Every name is a name that passed [storename.ValidPostgresIdentifier] and is
// quoted as an identifier. The values are bind parameters: the limit ($1) and the flag set ($2).
//
// The statement bounds what the server sends. A config that is over the limit is answered as NULL and a flag that tells
// so, so that no value over the limit leaves the server: a size is taken from the text of the value, and the limit is
// the most that one value can be of a file.
func (s *Store) query(key storekit.PostgresKey, limit int64) (string, []any) {
	relation := pgx.Identifier{key.Table}
	if key.Schema != "" {
		relation = pgx.Identifier{key.Schema, key.Table}
	}

	config := pgx.Identifier{s.columns.Config}.Sanitize()
	size := "octet_length(" + config + "::text) > $1::bigint"

	sql := "SELECT " + pgx.Identifier{s.columns.FlagName}.Sanitize() + ", CASE WHEN " + size + " THEN NULL ELSE " +
		config + " END, " + size + " FROM " + relation.Sanitize()

	if key.Flagset == "" {
		return sql, []any{limit}
	}

	return sql + " WHERE " + pgx.Identifier{s.columns.Flagset}.Sanitize() + " = $2", []any{limit, key.Flagset}
}

// failure maps the error of a query. A column of the setting that the table does not have is logged, with the names of
// the table and the columns (they are setting, not secret): the reader tells only that the read failed.
func (s *Store) failure(ctx context.Context, key storekit.PostgresKey, err error) error {
	failed := classify(ctx, err)

	if errors.Is(failed, ErrColumn) {
		s.logger.LogAttrs(ctx, slog.LevelError, "postgresql table: a configured column is not in the table",
			slog.String("table", key.Table), slog.String("flagName", s.columns.FlagName),
			slog.String("config", s.columns.Config), slog.String("flagset", s.columns.Flagset))
	}

	return failed
}
