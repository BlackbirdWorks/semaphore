// Package respfake is a loopback server that answers every command with one raw RESP reply: the way to give a client a
// malformed or unexpected answer that a real server never sends.
package respfake

import (
	"bufio"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// HelloRESP2 answers the HELLO 2 that go-redis sends when it opens a connection.
	HelloRESP2 = "*2\r\n$6\r\nserver\r\n$5\r\nredis\r\n"
	// HelloRESP3 answers the HELLO 3 that valkey-go sends when it opens a connection.
	HelloRESP3 = "%1\r\n+server\r\n+valkey\r\n"
)

// Serve runs a server until the end of the test and returns its address. A command HELLO gets hello, CLIENT, SELECT
// and AUTH get +OK, and every other command gets reply. An empty reply closes the connection at the first other
// command, as a server that drops the client does.
func Serve(tb testing.TB, hello, reply string) string {
	tb.Helper()

	listener, err := (&net.ListenConfig{}).Listen(tb.Context(), "tcp", "127.0.0.1:0")
	require.NoError(tb, err)
	tb.Cleanup(func() { assert.NoError(tb, listener.Close()) })

	go func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			go serveConn(conn, hello, reply)
		}
	}()

	return listener.Addr().String()
}

// serveConn answers one reply for each command that it reads, so a pipeline of commands gets as many replies.
func serveConn(conn net.Conn, hello, reply string) {
	defer func() { _ = conn.Close() }()

	reader := bufio.NewReader(conn)
	for {
		name, ok := readCommand(reader)
		if !ok {
			return
		}

		answer := reply

		switch name {
		case "HELLO":
			answer = hello
		case "CLIENT", "SELECT", "AUTH":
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

// readCommand reads one command (an array of bulk strings) and returns its name in upper case.
func readCommand(reader *bufio.Reader) (string, bool) {
	head, err := reader.ReadString('\n')
	if err != nil || len(head) < 3 || head[0] != '*' {
		return "", false
	}

	count, err := strconv.Atoi(strings.TrimSpace(head[1:]))
	if err != nil {
		return "", false
	}

	name := ""

	for index := range count {
		sizeLine, readErr := reader.ReadString('\n')
		if readErr != nil || len(sizeLine) < 3 || sizeLine[0] != '$' {
			return "", false
		}

		size, convErr := strconv.Atoi(strings.TrimSpace(sizeLine[1:]))
		if convErr != nil {
			return "", false
		}

		word := make([]byte, size+len("\r\n"))

		_, readErr = io.ReadFull(reader, word)
		if readErr != nil {
			return "", false
		}

		if index == 0 {
			name = strings.ToUpper(string(word[:size]))
		}
	}

	return name, true
}
