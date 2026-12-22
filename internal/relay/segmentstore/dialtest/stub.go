package dialtest

import (
	"bufio"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	// maxArgs bounds the arguments of one command that the stub reads, and the size of one argument.
	maxArgs = 1 << 12
	// beforeMembers is the arguments of SMISMEMBER before its members: the command and the key.
	beforeMembers = 2
	// crlf is the end of a bulk string.
	crlf = 2
)

// The commands that the stub takes by name in more than one place.
const (
	cmdGet        = "GET"
	cmdExists     = "EXISTS"
	cmdStrlen     = "STRLEN"
	cmdSMIsMember = "SMISMEMBER"
	cmdHello      = "HELLO"
	cmdAuth       = "AUTH"
)

// pipelinedBuffer is how many reads of the watchers [Stub.Pipelined] holds before it drops the news of one.
const pipelinedBuffer = 64

var errProtocol = errors.New("not a command")

// Stub is a loopback store. Its listener is open from the start and it is closed when the test ends. It speaks the
// handshake of go-redis and valkey-go (HELLO, CLIENT, SELECT, CLUSTER, PING) and the commands of the segment
// providers (SMISMEMBER, GET) over the sets and values it was given; [Stub.Answer] replaces every reply.
type Stub struct {
	sets map[string]map[string]bool
	// zsets are the sorted sets, member to score.
	zsets  map[string]map[string]int64
	values map[string]string
	// hashes are the hashes that HMGET reads, field to value.
	hashes map[string]map[string]string
	ln     net.Listener
	conns  map[net.Conn]struct{}
	// pipelined gets the size of every read that the watcher of a hold made, once the hold has gone on after it.
	pipelined chan int
	// answer is the raw reply to every command when set: a pointer to "" closes the connection at the first command.
	answer atomic.Pointer[string]
	// extra is what the flag source tests arrange: faults, credentials, the log of commands, a cluster.
	extra extras
	// storeTime is the answer of TIME in milliseconds (zero: the clock).
	storeTime atomic.Int64
	// replica makes ROLE answer as a replica does.
	replica atomic.Bool
	wg      sync.WaitGroup
	// accepting is the accept loop, which ends when the listener is closed.
	accepting sync.WaitGroup
	mu        sync.Mutex
}

// StartStub starts a stub that holds the sets (a key and its members) and the string values (a key and its value).
func StartStub(t *testing.T, sets map[string][]string, values map[string]string) *Stub {
	t.Helper()

	return listen(t, sets, values, nil)
}

// StartTLSStub is [StartStub] over TLS: the certificate of the stub (for 127.0.0.1) is signed by a CA that is the
// second result, a PEM bundle.
func StartTLSStub(t *testing.T, sets map[string][]string, values map[string]string) (*Stub, []byte) {
	t.Helper()

	cert, caPEM := serverCertificate(t)

	return listen(
		t,
		sets,
		values,
		&tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12},
	), caPEM
}

func listen(t *testing.T, sets map[string][]string, values map[string]string, tlsCfg *tls.Config) *Stub {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	if tlsCfg != nil {
		listener = tls.NewListener(listener, tlsCfg)
	}

	stub := &Stub{
		ln: listener, sets: map[string]map[string]bool{}, values: values, conns: map[net.Conn]struct{}{},
		pipelined: make(chan int, pipelinedBuffer),
	}

	if stub.values == nil {
		stub.values = map[string]string{}
	}

	for key, members := range sets {
		stub.sets[key] = map[string]bool{}

		for _, member := range members {
			stub.sets[key][member] = true
		}
	}

	stub.accepting.Go(stub.accept)

	t.Cleanup(func() {
		//nolint:errcheck // best-effort stub teardown or simulated partial write
		_ = listener.Close()

		// the accept loop ends with the listener, so no connection is registered after the sweep below
		stub.accepting.Wait()

		stub.mu.Lock()

		for conn := range stub.conns {
			//nolint:errcheck // best-effort stub teardown or simulated partial write
			_ = conn.Close()
		}

		stub.mu.Unlock()
		stub.wg.Wait()
	})

	return stub
}

// Pipelined gets the number of bytes of each read that a hold made while the client sent more input behind the held
// command: a test that pipelines waits on it until the stub has seen what it sent. A read that finds the channel full
// is not reported.
func (s *Stub) Pipelined() <-chan int { return s.pipelined }

// Address is the host:port of the stub.
func (s *Stub) Address() string { return s.ln.Addr().String() }

// Answer makes the stub reply to every command, the handshake included, with raw (RESP bytes); an empty reply makes
// it close the connection at the first command, like a store that is not a store.
func (s *Stub) Answer(raw string) { s.answer.Store(&raw) }

func (s *Stub) accept() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}

		s.mu.Lock()
		s.conns[conn] = struct{}{}
		s.mu.Unlock()

		s.wg.Go(func() { s.serve(conn) })
	}
}

func (s *Stub) serve(conn net.Conn) {
	//nolint:errcheck // best-effort stub teardown or simulated partial write
	defer func() { _ = conn.Close() }() // Stop may have closed it first, a stub has no one to tell

	held := &stashConn{Conn: conn, pipelined: s.pipelined}
	reader := bufio.NewReader(held)

	sess := session{held: held}

	for {
		args, err := readCommand(reader)
		if err != nil {
			return
		}

		reply, ok := s.dispatch(&sess, args)
		if !ok {
			return
		}

		_, err = io.WriteString(conn, reply)
		if err != nil {
			return
		}
	}
}

// reply is the answer to one command; false closes the connection.
func (s *Stub) reply(args []string) (string, bool) {
	if raw := s.answer.Load(); raw != nil {
		return *raw, *raw != ""
	}

	switch strings.ToUpper(args[0]) {
	case cmdHello:
		if len(args) > 1 && args[1] == "2" {
			return "*2\r\n$6\r\nserver\r\n$6\r\nvalkey\r\n", true
		}

		return "%1\r\n+server\r\n+valkey\r\n", true
	case "CLIENT", "SELECT", cmdAuth:
		return "+OK\r\n", true
	case "CLUSTER":
		return "-ERR This instance has cluster support disabled\r\n", true // a standalone store
	case "PING":
		return "+PONG\r\n", true
	case cmdSMIsMember:
		return s.smismember(args), true
	case "SSCAN", "HMGET":
		return s.collection(args), true
	case cmdGet:
		s.mu.Lock()
		value, found := s.values[args[1]]
		s.mu.Unlock()

		if !found {
			return "$-1\r\n", true
		}

		return "$" + strconv.Itoa(len(value)) + "\r\n" + value + "\r\n", true
	}

	return "-ERR unknown command\r\n", true
}

// smismember answers SMISMEMBER key member...: one flag for each member.
func (s *Stub) smismember(args []string) string {
	if len(args) <= beforeMembers {
		return replyWrongArgs
	}

	var out strings.Builder

	_, _ = out.WriteString("*" + strconv.Itoa(len(args)-beforeMembers) + "\r\n")

	for _, member := range args[beforeMembers:] {
		_, _ = out.WriteString(":" + strconv.Itoa(boolInt(s.sets[args[1]][member])) + "\r\n")
	}

	return out.String()
}

// collection answers the commands that read a set or a hash.
func (s *Stub) collection(args []string) string {
	if strings.EqualFold(args[0], "SSCAN") {
		return s.sscan(args)
	}

	return s.hmget(args)
}

// sscan answers SSCAN key cursor [options] with the whole set in one page and the cursor 0, which ends the scan: a
// reader that follows the cursor reads every member once. A key that is no set is an empty set, as in a store.
func (s *Stub) sscan(args []string) string {
	const argsOfSScan = 3 // SSCAN key cursor

	if len(args) < argsOfSScan {
		return replyWrongArgs
	}

	s.mu.Lock()
	members := slices.Sorted(maps.Keys(s.sets[args[1]]))
	s.mu.Unlock()

	var out strings.Builder

	_, _ = out.WriteString("*2\r\n" + bulk("0") + "*" + strconv.Itoa(len(members)) + "\r\n")

	for _, member := range members {
		_, _ = out.WriteString(bulk(member))
	}

	return out.String()
}

// hmget answers HMGET key field...: one value for each field, nil for a field the hash does not have.
func (s *Stub) hmget(args []string) string {
	const argsOfHMGet = 3 // HMGET key field

	if len(args) < argsOfHMGet {
		return replyWrongArgs
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	var out strings.Builder

	_, _ = out.WriteString("*" + strconv.Itoa(len(args)-beforeMembers) + "\r\n")

	for _, field := range args[beforeMembers:] {
		value, found := s.hashes[args[1]][field]
		if !found {
			_, _ = out.WriteString("$-1\r\n")

			continue
		}

		_, _ = out.WriteString(bulk(value))
	}

	return out.String()
}

func boolInt(b bool) int {
	if b {
		return 1
	}

	return 0
}

// readCommand reads one command: an array of bulk strings.
func readCommand(reader *bufio.Reader) ([]string, error) {
	count, err := readLength(reader, "*", maxArgs)
	if err != nil || count < 1 {
		return nil, fmt.Errorf("command header: %w", errors.Join(err, errProtocol))
	}

	args := make([]string, 0, count)

	for range count {
		size, sizeErr := readLength(reader, "$", maxArgs)
		if sizeErr != nil {
			return nil, sizeErr
		}

		buf := make([]byte, size+crlf)

		_, readErr := io.ReadFull(reader, buf)
		if readErr != nil {
			return nil, fmt.Errorf("argument: %w", readErr)
		}

		args = append(args, string(buf[:size]))
	}

	return args, nil
}

// readLength reads a line that is a prefix and a number, at most limit.
func readLength(reader *bufio.Reader, prefix string, limit int) (int, error) {
	// a line that does not end within the buffer of the reader is not a length: the peer is not read to the end of it
	raw, err := reader.ReadSlice('\n')
	if err != nil {
		return 0, fmt.Errorf("line: %w", errors.Join(err, errProtocol))
	}

	line, found := strings.CutPrefix(string(raw), prefix)

	size, err := strconv.Atoi(strings.TrimSpace(line))
	if !found || err != nil || size < 0 || size > limit {
		return 0, fmt.Errorf("length: %w", errProtocol)
	}

	return size, nil
}
