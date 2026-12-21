// Package pgfake is a PostgreSQL server fake for tests: it speaks the wire protocol (through the pgproto3 package of
// the driver) on a loopback port and answers the statement the PostgreSQL flag source sends: the name column and the
// config column of a table (the config is NULL, and a third column says so, when it is over the limit that the
// statement binds), with the rows of one flag set when the statement asks for them. The tables are the ones that the
// test fills, and every name is a quoted identifier.
//
// It checks the password in clear text, answers like the server for a missing table, a missing column and a missing
// privilege, speaks TLS when it is given a configuration, and can fail, hang or drop the connection. It counts the
// rows and the bytes it sent. It is no SQL engine: any other statement is an error of the server.
package pgfake

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/url"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// The faults.
const (
	// FaultNone answers.
	FaultNone Fault = iota
	// FaultPermission answers with "permission denied for table" (42501): the role cannot select.
	FaultPermission
	// FaultShutdown answers with "terminating connection due to administrator command" (57P01): a failure that may
	// pass.
	FaultShutdown
	// FaultDrop closes the connection without an answer.
	FaultDrop
)

// The stampings.
const (
	// StampNone is a table without the column updated_at (the table of GO Feature Flag).
	StampNone Stamping = iota
	// StampColumn is a table with the timestamptz column and no trigger.
	StampColumn
	// StampTrigger is a table with the column and the BEFORE INSERT OR UPDATE row trigger.
	StampTrigger
	// StampReplicaTrigger is a table whose trigger is enabled for the replica role only (ENABLE REPLICA TRIGGER): it
	// does not fire in normal operation.
	StampReplicaTrigger
	// StampColumnListTrigger is a table whose trigger is BEFORE UPDATE OF some columns: it does not fire for every
	// update.
	StampColumnListTrigger
	// StampWhenTrigger is a table whose trigger has a WHEN condition: it does not fire for every update.
	StampWhenTrigger
)

// Fault is what the server does with the next statements.
type Fault int

// Columns are the names of the columns of a table.
type Columns struct{ FlagName, Flagset, Config string }

// Row is one row of a table. A nil Config is NULL, and so is the name of a row with NullName.
type Row struct {
	Config *string
	Name   string
	// Flagset is the flag set of the row.
	Flagset string
	// UpdatedMs is the update time of the row in UTC milliseconds, for a table with the column updated_at; HasUpdated
	// says that it is not NULL.
	UpdatedMs  int64
	NullName   bool
	HasUpdated bool
}

// Stamping is what the table has of the update column: nothing, the column only, or the column and its trigger.
type Stamping int

type table struct {
	columns  Columns
	rows     []Row
	stamping Stamping
}

// Server is a PostgreSQL fake on a loopback port. Its listener is open from New on.
type Server struct {
	listener    net.Listener
	changed     chan struct{}
	tlsConfig   *tls.Config
	done        chan struct{}
	hold        func(context.Context) error
	holdStart   func(context.Context) error
	tables      map[string]*table
	user        string
	password    string
	conns       []net.Conn
	statements  []string
	probes      []string
	arguments   [][]string
	startups    []map[string]string
	wg          sync.WaitGroup
	opened      int
	rowsSent    int
	configBytes int
	open        int
	fault       Fault
	probeFault  Fault
	clockMs     int64
	hasClock    bool
	standby     bool
	mu          sync.Mutex
}

// DefaultColumns are the column names of GO Feature Flag.
func DefaultColumns() Columns {
	return Columns{FlagName: "flag_name", Flagset: "flagset", Config: "config"}
}

// At is the row with the update time in UTC milliseconds.
func (r Row) At(ms int64) Row {
	r.UpdatedMs, r.HasUpdated = ms, true

	return r
}

// JSON is a row with the JSON text as its config.
func JSON(name, config string) Row { return Row{Name: name, Config: &config} }

// InFlagset is the row with the flag set.
func (r Row) InFlagset(flagset string) Row {
	r.Flagset = flagset

	return r
}

// New starts the server, and closes it when the test ends.
func New(tb testing.TB) *Server {
	tb.Helper()

	return start(tb, nil)
}

// NewTLS starts a server that speaks TLS with the configuration (its certificate and its versions) to a client that
// asks for it, and refuses nothing else.
func NewTLS(tb testing.TB, cfg *tls.Config) *Server {
	tb.Helper()

	return start(tb, cfg)
}

func start(tb testing.TB, cfg *tls.Config) *Server {
	tb.Helper()

	listener, err := (&net.ListenConfig{}).Listen(tb.Context(), "tcp", "127.0.0.1:0")
	require.NoError(tb, err)

	srv := &Server{
		listener:  listener,
		tlsConfig: cfg,
		done:      make(chan struct{}),
		tables:    map[string]*table{},
		changed:   make(chan struct{}),
	}

	srv.wg.Go(srv.accept)

	tb.Cleanup(srv.Close)

	return srv
}

// Host is the address of the server, host and port.
func (s *Server) Host() string { return s.listener.Addr().String() }

// URI is the connection string of the server with the credentials, for the database "flags" and a client that asks
// for TLS when the server speaks it (sslmode=require) and for none otherwise (sslmode=disable).
func (s *Server) URI(user, password string) string {
	mode := "disable"
	if s.tlsConfig != nil {
		mode = "require"
	}

	return "postgres://" + url.UserPassword(user, password).String() + "@" + s.Host() + "/flags?sslmode=" + mode
}

// Require makes the server ask for the password of the user, in clear text.
func (s *Server) Require(user, password string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.user, s.password = user, password
}

func key(schema, name string) string { return schema + "." + name }

// Set makes the table with the default columns of GO Feature Flag and the rows. An empty schema is the search path.
func (s *Server) Set(schema, name string, rows ...Row) {
	s.Define(schema, name, DefaultColumns(), rows...)
}

// Define is [Server.Set] with the column names.
func (s *Server) Define(schema, name string, columns Columns, rows ...Row) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.tables[key(schema, name)] = &table{columns: columns, rows: slices.Clone(rows)}
}

// Drop removes the table.
func (s *Server) Drop(schema, name string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.tables, key(schema, name))
}

// Inject makes the statements fail the way the fault says until it is called again with [FaultNone].
func (s *Server) Inject(fault Fault) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.fault = fault
}

// InjectProbe makes the statements that ask the catalog (and only those) fail the way the fault says until it is
// called again with [FaultNone]. A fault of [Server.Inject] applies to them too.
func (s *Server) InjectProbe(fault Fault) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.probeFault = fault
}

// Hold makes the statements wait for hook before they are answered; a hook that returns an error closes the
// connection. The context of the hook ends when the connection or the server closes. Nil removes the hold.
func (s *Server) Hold(hook func(context.Context) error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.hold = hook
}

// HoldStartup is [Server.Hold] for the start of a connection: it waits before it answers the login.
func (s *Server) HoldStartup(hook func(context.Context) error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.holdStart = hook
}

// Statements are the statements the server received so far, as the text that the client sent.
func (s *Server) Statements() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.statements)
}

// Arguments are the bind parameters of each statement, in the order of Statements.
func (s *Server) Arguments() [][]string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.arguments)
}

// RowsSent is the number of rows the server wrote to a client so far.
func (s *Server) RowsSent() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.rowsSent
}

// ConfigBytesSent is the number of bytes of the config column that the server wrote to a client so far.
func (s *Server) ConfigBytesSent() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.configBytes
}

// StartupParams are the parameters of the start of each connection, in the order they were opened (the user, the
// database, the application name and the like).
func (s *Server) StartupParams() []map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.startups)
}

// Connections is the number of connections that clients opened so far.
func (s *Server) Connections() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.opened
}

// Close stops the server and closes its connections. It is safe to call twice.
func (s *Server) Close() {
	s.mu.Lock()

	select {
	case <-s.done:
		s.mu.Unlock()

		return
	default:
		close(s.done)
	}

	conns := slices.Clone(s.conns)
	s.mu.Unlock()

	//nolint:errcheck // best-effort close in test fake/helper
	_ = s.listener.Close()

	for _, conn := range conns {
		//nolint:errcheck // best-effort close in test fake/helper
		_ = conn.Close()
	}

	s.wg.Wait()
}

// AwaitNoConnections blocks until no client connection is open, or until ctx ends.
func (s *Server) AwaitNoConnections(ctx context.Context) error {
	for {
		s.mu.Lock()
		open, changed := s.open, s.changed
		s.mu.Unlock()

		if open == 0 {
			return nil
		}

		select {
		case <-changed:
		case <-ctx.Done():
			return fmt.Errorf("pgfake: %d connections are open: %w", open, ctx.Err())
		}
	}
}
