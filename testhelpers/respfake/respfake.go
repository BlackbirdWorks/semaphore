// Package respfake is a loopback server that answers every command with one raw RESP reply: the way to give a client a
// malformed or unexpected answer that a real server never sends.
package respfake

import (
	"bufio"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
)

const (
	// HelloRESP2 answers the HELLO 2 that go-redis sends when it opens a connection.
	HelloRESP2 = "*2\r\n$6\r\nserver\r\n$5\r\nredis\r\n"
	// HelloRESP3 answers the HELLO 3 that valkey-go sends when it opens a connection.
	HelloRESP3 = "%1\r\n+server\r\n+valkey\r\n"
)

// The limits of a command that the stub reads: the words of a command and the bytes of a word. A client that asks for
// more is dropped, as a server drops a request it refuses.
const (
	maxWords     = 1 << 10
	maxWordBytes = 1 << 28
)

// Server is a running fake: its address, the passwords that clients logged in with and a way to drop them.
type Server struct {
	// Addr is the address that the server listens on.
	Addr string

	byCommand map[string]string
	passwords []string
	conns     []net.Conn
	mu        sync.Mutex
}

// Serve runs a server until the end of the test and returns its address. A command HELLO gets hello, CLIENT, SELECT
// and AUTH get +OK, and every other command gets reply. An empty reply closes the connection at the first other
// command, as a server that drops the client does.
func Serve(tb testing.TB, hello, reply string) string {
	tb.Helper()

	return ServeRecording(tb, hello, reply).Addr
}

// ServeRecording is [Serve] and returns the server, which records the password of each login (an AUTH, or the AUTH
// option of a HELLO) and can drop the open connections.
func ServeRecording(tb testing.TB, hello, reply string) *Server {
	tb.Helper()

	return listen(tb, hello, reply, nil)
}

// ServeByCommand is [Serve] with a reply of its own for each command named in replies (names in upper case, such as
// ZRANK): a pipeline of different commands gets a different reply for each. Every other command gets reply.
func ServeByCommand(tb testing.TB, hello, reply string, replies map[string]string) string {
	tb.Helper()

	return listen(tb, hello, reply, replies).Addr
}

func listen(tb testing.TB, hello, reply string, byCommand map[string]string) *Server {
	tb.Helper()

	listener, err := (&net.ListenConfig{}).Listen(tb.Context(), "tcp", "127.0.0.1:0")
	require.NoError(tb, err)
	tb.Cleanup(func() { assert.NoError(tb, listener.Close()) })

	srv := &Server{Addr: listener.Addr().String(), byCommand: byCommand}

	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			srv.mu.Lock()
			srv.conns = append(srv.conns, conn)
			srv.mu.Unlock()

			go srv.serveConn(conn, hello, reply)
		}
	}()

	return srv
}

// Passwords returns the password of each login so far, in the order that the server read them.
func (s *Server) Passwords() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]string(nil), s.passwords...)
}

// DropConnections closes every connection that is open now: the clients must connect again.
func (s *Server) DropConnections() {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, conn := range s.conns {
		//nolint:errcheck // best-effort close in test fake/helper
		_ = conn.Close()
	}

	s.conns = nil
}

func (s *Server) record(password string) {
	s.mu.Lock()
	s.passwords = append(s.passwords, password)
	s.mu.Unlock()
}

// serveConn answers one reply for each command that it reads, so a pipeline of commands gets as many replies.
func (s *Server) serveConn(conn net.Conn, hello, reply string) {
	//nolint:errcheck // best-effort close in test fake/helper
	defer func() { _ = conn.Close() }()

	reader := bufio.NewReader(conn)
	for {
		words, ok := readCommand(reader)
		if !ok {
			return
		}

		answer := reply

		name := strings.ToUpper(words[0])
		if own, is := s.byCommand[name]; is {
			answer = own
		}

		switch name {
		case "HELLO":
			answer = hello

			s.recordHello(words)
		case "AUTH":
			answer = "+OK\r\n"

			s.record(words[len(words)-1])
		case "CLIENT", "SELECT":
			answer = "+OK\r\n"
		}

		if answer == "" {
			return
		}

		_, writeErr := io.WriteString(conn, answer)
		if writeErr != nil {
			return
		}
	}
}

// recordHello records the password of the AUTH option of a HELLO: HELLO 3 AUTH user password.
func (s *Server) recordHello(words []string) {
	for index, word := range words {
		if strings.EqualFold(word, "AUTH") && index+2 < len(words) {
			s.record(words[index+2])

			return
		}
	}
}

// readCommand reads one command (an array of bulk strings) and returns its words.
func readCommand(reader *bufio.Reader) ([]string, bool) {
	count, ok := readLength(reader, '*', 1)
	if !ok || count > maxWords {
		return nil, false
	}

	words := make([]string, 0, count)

	for range count {
		size, sized := readLength(reader, '$', 0)
		if !sized || size > maxWordBytes {
			return nil, false
		}

		// read what the client sends, not what it says it will send: a length that lies allocates nothing
		want := int64(size) + int64(len("\r\n"))

		word, err := boundedio.Read(io.LimitReader(reader, want), want)
		if err != nil || len(word) != size+len("\r\n") {
			return nil, false
		}

		words = append(words, string(word[:size]))
	}

	return words, true
}

// readLength reads a line that is a marker and a number of at least least, and returns the number.
func readLength(reader *bufio.Reader, marker byte, least int) (int, bool) {
	line, err := reader.ReadString('\n')
	if err != nil || len(line) < 3 || line[0] != marker {
		return 0, false
	}

	number, err := strconv.Atoi(strings.TrimSpace(line[1:]))
	if err != nil || number < least {
		return 0, false
	}

	return number, true
}
