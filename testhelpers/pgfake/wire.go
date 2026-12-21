package pgfake

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"maps"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

// The type identifiers of the answer: text for the name, jsonb for the config.
const (
	oidText  = 25
	oidJSONB = 3802
	oidBool  = 16
)

// pingStatement is what a pgx pool sends to check a connection.
const pingStatement = "-- ping"

// The SQLSTATE codes the fake sends.
const (
	stateSyntax        = "42601"
	stateUndefinedTbl  = "42P01"
	stateUndefinedCol  = "42703"
	statePrivilege     = "42501"
	stateAdminShutdown = "57P01"
	stateAuthFailed    = "28P01"
	stateFeature       = "0A000"
)

// The two statements of the fake. ident is a quoted identifier ("" is a quote in the name). The plain one reads the two
// columns; the guarded one is the statement of the flag source: a config that is over the limit ($1) is NULL, and a
// third column says so.
const (
	ident = `"((?:[^"]|"")+)"`
	rel   = `(?:` + ident + `\.)?` + ident
	size  = `octet_length\(` + ident + `::text\) > \$1::bigint`
)

var (
	plainStatement = regexp.MustCompile(
		`^SELECT ` + ident + `, ` + ident + ` FROM ` + rel + `(?: WHERE ` + ident + ` = \$1)?(?: ORDER BY ` + ident + `)?$`,
	)
	guardedStatement = regexp.MustCompile(
		`^SELECT ` + ident + `, CASE WHEN ` + size + ` THEN NULL ELSE ` + ident + ` END, ` +
			size + ` FROM ` + rel + `(?: WHERE ` + ident + ` = \$2)?$`,
	)
)

// request is a statement the fake understands.
type request struct {
	nameCol, configCol, schema, table, flagsetCol string
	kind                                          kind
	guarded                                       bool
	delta                                         bool
	distinct                                      bool
}

// parse reads a statement, and reports false for any other.
func parse(query string) (request, bool) {
	if req, ok := parseSnapshot(query); ok {
		return req, true
	}

	if found := guardedStatement.FindStringSubmatch(query); found != nil {
		if found[2] != found[3] || found[3] != found[4] {
			return request{}, false
		}

		return request{
			nameCol: unquote(
				found[1],
			),
			configCol:  unquote(found[2]),
			schema:     unquote(found[5]),
			table:      unquote(found[6]),
			flagsetCol: unquote(found[7]),
			guarded:    true,
		}, true
	}

	if found := plainStatement.FindStringSubmatch(query); found != nil {
		return request{
			nameCol: unquote(
				found[1],
			),
			configCol:  unquote(found[2]),
			schema:     unquote(found[3]),
			table:      unquote(found[4]),
			flagsetCol: unquote(found[5]),
		}, true
	}

	return request{}, false
}

func unquote(name string) string { return strings.ReplaceAll(name, `""`, `"`) }

func (s *Server) accept() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}

		s.mu.Lock()
		s.conns = append(s.conns, conn)
		s.opened++
		s.open++
		s.signal()
		s.mu.Unlock()

		s.wg.Go(func() {
			defer s.left(conn)

			s.serve(conn)
		})
	}
}

// signal wakes the waiters of [Server.AwaitNoConnections]. The caller holds the lock.
func (s *Server) signal() {
	close(s.changed)
	s.changed = make(chan struct{})
}

// left closes a connection that the server is done with.
func (s *Server) left(conn net.Conn) {
	//nolint:errcheck // best-effort close in test fake/helper
	_ = conn.Close()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.open--
	s.signal()
}

// waiting runs the hook with a context that ends when the server closes or when the client goes away (it sends nothing
// while it waits for an answer, so anything it sends, or the end of the connection, is the end of the wait). It reports
// false when the connection is over.
func (s *Server) waiting(backend *pgproto3.Backend, conn net.Conn, hook func(context.Context) error) bool {
	if hook == nil {
		return true
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	gone := make(chan struct{})

	go func() {
		defer close(gone)

		_, err := backend.Receive()
		if err == nil || !isTimeout(err) {
			cancel()
		}
	}()

	go func() {
		select {
		case <-s.done:
			cancel()
		case <-ctx.Done():
		}
	}()

	err := hook(ctx)

	//nolint:errcheck // best-effort socket deadline update
	_ = conn.SetReadDeadline(time.Unix(1, 0))

	<-gone

	//nolint:errcheck // best-effort socket deadline update
	_ = conn.SetReadDeadline(time.Time{})

	return err == nil && ctx.Err() == nil
}

func isTimeout(err error) bool {
	netErr, ok := errors.AsType[net.Error](err)

	return ok && netErr.Timeout()
}

// serve is one connection: the start, then the statements.
func (s *Server) serve(conn net.Conn) {
	conn, backend, ok := s.startup(conn)
	if !ok {
		return
	}

	var (
		query string
		args  []string
	)

	for {
		msg, err := backend.Receive()
		if err != nil {
			return
		}

		switch typed := msg.(type) {
		case *pgproto3.Parse:
			query = typed.Query
		case *pgproto3.Bind:
			args = args[:0]
			for _, param := range typed.Parameters {
				args = append(args, string(param))
			}
		case *pgproto3.Query:
			if !s.answer(backend, conn, typed.String, nil, true) {
				return
			}
		case *pgproto3.Sync:
			if !s.answer(backend, conn, query, args, false) {
				return
			}
		case *pgproto3.Terminate:
			return
		}
	}
}

// startup answers the first messages of a connection, up to the first ReadyForQuery. It returns the connection (the
// one that speaks TLS after an SSL request).
func (s *Server) startup(conn net.Conn) (net.Conn, *pgproto3.Backend, bool) {
	backend := pgproto3.NewBackend(conn, conn)

	for {
		msg, err := backend.ReceiveStartupMessage()
		if err != nil {
			return nil, nil, false
		}

		switch typed := msg.(type) {
		case *pgproto3.SSLRequest:
			conn, backend, err = s.answerSSL(conn, backend)
			if err != nil {
				return nil, nil, false
			}
		case *pgproto3.GSSEncRequest:
			_, err = conn.Write([]byte("N"))
			if err != nil {
				return nil, nil, false
			}
		case *pgproto3.StartupMessage:
			_, secure := conn.(*tls.Conn)
			if s.tlsConfig != nil && !secure {
				return nil, nil, false
			}

			s.mu.Lock()
			s.startups = append(s.startups, maps.Clone(typed.Parameters))
			s.mu.Unlock()

			if !s.login(backend, conn, typed.Parameters["user"]) {
				return nil, nil, false
			}

			return conn, backend, true
		default:
			return nil, nil, false
		}
	}
}

// answerSSL answers a request for TLS: yes, and the connection speaks it from then on, when the server has a
// configuration; no otherwise.
func (s *Server) answerSSL(conn net.Conn, backend *pgproto3.Backend) (net.Conn, *pgproto3.Backend, error) {
	if s.tlsConfig == nil {
		_, err := conn.Write([]byte("N"))
		if err != nil {
			return nil, nil, fmt.Errorf("pgfake: %w", err)
		}

		return conn, backend, nil
	}

	_, err := conn.Write([]byte("S"))
	if err != nil {
		return nil, nil, fmt.Errorf("pgfake: %w", err)
	}

	secure := tls.Server(conn, s.tlsConfig)

	return secure, pgproto3.NewBackend(secure, secure), nil
}

// login checks the password and sends the end of the start.
func (s *Server) login(backend *pgproto3.Backend, conn net.Conn, user string) bool {
	s.mu.Lock()
	want, password, hold := s.user, s.password, s.holdStart
	s.mu.Unlock()

	if !s.waiting(backend, conn, hold) {
		return false
	}

	if want != "" {
		backend.Send(&pgproto3.AuthenticationCleartextPassword{})

		if backend.Flush() != nil {
			return false
		}

		msg, err := backend.Receive()
		if err != nil {
			return false
		}

		given, isPassword := msg.(*pgproto3.PasswordMessage)
		if !isPassword || user != want || given.Password != password {
			text := "password authentication failed for user " + strconv.Quote(user)
			backend.Send(failure("FATAL", stateAuthFailed, text))

			return backend.Flush() == nil
		}
	}

	backend.Send(&pgproto3.AuthenticationOk{})
	backend.Send(&pgproto3.ParameterStatus{Name: "server_version", Value: "16.0"})
	backend.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
	backend.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
	backend.Send(&pgproto3.BackendKeyData{ProcessID: 1, SecretKey: []byte{1, 2, 3, 4}})
	backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})

	return backend.Flush() == nil
}

func failure(severity, code, message string) *pgproto3.ErrorResponse {
	return &pgproto3.ErrorResponse{Severity: severity, Code: code, Message: message}
}

// answer replies to one statement. It reports false when the connection is over.
func (s *Server) answer(backend *pgproto3.Backend, conn net.Conn, query string, args []string, simple bool) bool {
	s.mu.Lock()
	if isProbe(query) {
		s.probes = append(s.probes, query)
	} else {
		s.statements = append(s.statements, query)
		s.arguments = append(s.arguments, slices.Clone(args))
	}

	fault, hold := s.fault, s.hold
	if isProbe(query) && fault == FaultNone {
		fault = s.probeFault
	}

	s.mu.Unlock()

	if !s.waiting(backend, conn, hold) {
		return false
	}

	if fault == FaultDrop {
		return false
	}

	if !simple {
		backend.Send(&pgproto3.ParseComplete{})
		backend.Send(&pgproto3.BindComplete{})
	}

	if strings.TrimSpace(query) == pingStatement {
		// the ping of a connection pool: nothing to run, and it is a comment
		backend.Send(&pgproto3.EmptyQueryResponse{})
		backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})

		return backend.Flush() == nil
	}

	req, rows, problem := s.dispatch(query, args, fault)
	if problem != nil {
		backend.Send(problem)
	} else if !s.sendRows(backend, req, rows) {
		return false
	}

	backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})

	return backend.Flush() == nil
}

// sendRows writes the answer one row at a time, so that a client that goes away stops the answer. It reports false when
// the connection is gone.
func (s *Server) sendRows(backend *pgproto3.Backend, req *request, rows [][][]byte) bool {
	backend.Send(&pgproto3.RowDescription{Fields: req.fields()})

	for _, row := range rows {
		backend.Send(&pgproto3.DataRow{Values: row})

		if backend.Flush() != nil {
			return false
		}

		s.count(req, row)
	}

	backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT " + strconv.Itoa(len(rows)))})

	return true
}

// dispatch runs the statement of the catalog or the statement of a read.
func (s *Server) dispatch(query string, args []string, fault Fault) (*request, [][][]byte, *pgproto3.ErrorResponse) {
	if isProbe(query) {
		return s.runProbe(args, fault)
	}

	return s.run(query, args, fault)
}

// run evaluates the statement: the rows of the answer, or the error of the server.
func (s *Server) run(query string, args []string, fault Fault) (*request, [][][]byte, *pgproto3.ErrorResponse) {
	req, ok := parse(query)
	if !ok {
		return nil, nil, failure("ERROR", stateSyntax, "fake: unsupported statement")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if problem := faulted(fault, req.table); problem != nil {
		return &req, nil, problem
	}

	tbl, exists := s.tables[key(req.schema, req.table)]
	if !exists {
		return &req, nil, failure("ERROR", stateUndefinedTbl, "relation "+strconv.Quote(req.table)+" does not exist")
	}

	if req.nameCol != tbl.columns.FlagName || req.configCol != tbl.columns.Config ||
		req.flagsetCol != "" && req.flagsetCol != tbl.columns.Flagset {
		return &req, nil, failure("ERROR", stateUndefinedCol, "column does not exist")
	}

	if req.kind == kindSnapshot && tbl.stamping == StampNone {
		return &req, nil, failure("ERROR", stateUndefinedCol, `column "updated_at" does not exist`)
	}

	limit, flagset, problem := arguments(&req, args)
	if req.kind == kindSnapshot {
		problem = nil
	}

	if problem != nil {
		return &req, nil, problem
	}

	if req.kind == kindSnapshot {
		return s.snapshot(&req, tbl, args)
	}

	return &req, tbl.answerFor(&req, limit, flagset), nil
}

// arguments reads the bind parameters of the statement: the limit of the guarded one, then the flag set.
func arguments(req *request, args []string) (int, *string, *pgproto3.ErrorResponse) {
	limit := -1
	rest := args

	if req.guarded {
		if len(rest) == 0 {
			return 0, nil, failure("ERROR", stateFeature, "fake: the limit is missing")
		}

		parsed, err := strconv.Atoi(rest[0])
		if err != nil {
			return 0, nil, failure("ERROR", stateFeature, "fake: the limit is no number")
		}

		limit, rest = parsed, rest[1:]
	}

	if req.flagsetCol == "" {
		return limit, nil, nil
	}

	if len(rest) != 1 {
		return 0, nil, failure("ERROR", stateFeature, "fake: one parameter expected")
	}

	return limit, &rest[0], nil
}

// answerFor is the rows of the table as the wire carries them: the name and the config in text, nil for NULL, and for
// the guarded statement a third column, true for a config over the limit (and then no config). With a flag set only
// its rows are in it.
func (t *table) answerFor(req *request, limit int, flagset *string) [][][]byte {
	var out [][][]byte

	texts := map[*string][]byte{} // rows that share one config share its bytes

	for _, row := range t.rows {
		if flagset != nil && row.Flagset != *flagset {
			continue
		}

		var config []byte

		if row.Config != nil {
			if texts[row.Config] == nil {
				texts[row.Config] = []byte(*row.Config)
			}

			config = texts[row.Config]
		}

		name := []byte(row.Name)
		if row.NullName {
			name = nil
		}

		values := [][]byte{name, config}

		if req.guarded {
			var over []byte

			if config != nil {
				over = []byte("f")

				if len(config) > limit {
					over, values[1] = []byte("t"), nil
				}
			}

			values = append(values, over)
		}

		out = append(out, values)
	}

	return out
}

// faulted is the error that a fault makes the server send, or nil.
func faulted(fault Fault, table string) *pgproto3.ErrorResponse {
	switch fault {
	case FaultShutdown:
		return failure("FATAL", stateAdminShutdown, "terminating connection due to administrator command")
	case FaultPermission:
		return failure("ERROR", statePrivilege, "permission denied for table "+table)
	case FaultNone, FaultDrop:
	}

	return nil
}
