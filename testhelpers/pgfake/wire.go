package pgfake

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"regexp"
	"slices"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

// The type identifiers of the answer: text for the name, jsonb for the config.
const (
	oidText  = 25
	oidJSONB = 3802
)

// The SQLSTATE codes the fake sends.
const (
	stateSyntax        = "42601"
	stateUndefinedTbl  = "42P01"
	stateUndefinedCol  = "42703"
	statePrivilege     = "42501"
	stateAdminShutdown = "57P01"
	statePassword      = "28P01"
	stateFeature       = "0A000"
)

var statement = regexp.MustCompile(
	`^SELECT "([^"]+)", "([^"]+)" FROM (?:"([^"]+)"\.)?"([^"]+)"(?: WHERE "([^"]+)" = \$1)?$`)

func (s *Server) accept() {
	defer s.wg.Done()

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

	_ = conn.SetReadDeadline(time.Unix(1, 0))

	<-gone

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
			backend.Send(failure("FATAL", statePassword, text))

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
	s.statements = append(s.statements, query)
	s.arguments = append(s.arguments, slices.Clone(args))
	fault, hold := s.fault, s.hold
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

	rows, problem := s.run(query, args, fault)
	if problem != nil {
		backend.Send(problem)
	} else {
		backend.Send(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{
			{Name: []byte("flag_name"), DataTypeOID: oidText, DataTypeSize: -1, TypeModifier: -1},
			{Name: []byte("config"), DataTypeOID: oidJSONB, DataTypeSize: -1, TypeModifier: -1},
		}})

		for _, row := range rows {
			backend.Send(&pgproto3.DataRow{Values: row})
		}

		backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT " + strconv.Itoa(len(rows)))})
	}

	backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})

	return backend.Flush() == nil
}

// run evaluates the statement: the rows of the answer, or the error of the server.
func (s *Server) run(query string, args []string, fault Fault) ([][][]byte, *pgproto3.ErrorResponse) {
	found := statement.FindStringSubmatch(query)
	if found == nil {
		return nil, failure("ERROR", stateSyntax, "fake: unsupported statement")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	switch fault {
	case FaultShutdown:
		return nil, failure("FATAL", stateAdminShutdown, "terminating connection due to administrator command")
	case FaultPermission:
		return nil, failure("ERROR", statePrivilege, "permission denied for table "+found[4])
	case FaultNone, FaultDrop:
	}

	tbl, exists := s.tables[key(found[3], found[4])]
	if !exists {
		return nil, failure("ERROR", stateUndefinedTbl, "relation "+strconv.Quote(found[4])+" does not exist")
	}

	nameCol, configCol, flagsetCol := found[1], found[2], found[5]

	if nameCol != tbl.columns.FlagName || configCol != tbl.columns.Config ||
		flagsetCol != "" && flagsetCol != tbl.columns.Flagset {
		return nil, failure("ERROR", stateUndefinedCol, "column does not exist")
	}

	if flagsetCol != "" && len(args) != 1 {
		return nil, failure("ERROR", stateFeature, "fake: one parameter expected")
	}

	return tbl.answerFor(flagsetCol != "", args), nil
}

// answerFor is the rows of the table as the wire carries them: the name and the config in text, nil for NULL. With
// bySet only the rows of the flag set in args are in it.
func (t *table) answerFor(bySet bool, args []string) [][][]byte {
	var out [][][]byte

	for _, row := range t.rows {
		if bySet && row.Flagset != args[0] {
			continue
		}

		var config []byte
		if row.Config != nil {
			config = []byte(*row.Config)
		}

		name := []byte(row.Name)
		if row.NullName {
			name = nil
		}

		out = append(out, [][]byte{name, config})
	}

	return out
}
