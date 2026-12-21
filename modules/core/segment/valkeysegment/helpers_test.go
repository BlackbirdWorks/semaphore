package valkeysegment_test

import (
	"bufio"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"
)

const (
	replyOK    = "+OK\r\n"
	cmdMULTI   = "MULTI"
	protoMax   = 1 << 20
	maxEntered = 1024
)

// stubServer is a loopback server that speaks enough RESP for the provider: PING, SMISMEMBER and EXISTS over a
// fake keyspace, and the handshake of valkey-go. It keeps its listener open from the start, counts the commands it
// served, and can fail, hang or answer wrongly on request.
type stubServer struct {
	ln       net.Listener
	sets     map[string]map[string]bool
	values   map[string]string            // string keys: the version keys
	hashes   map[string]map[string]string // hash keys: the metadata of the segments
	sorted   map[string][]string          // the sorted members of a set, cached for SSCAN, dropped when the set is written
	keys     map[string]bool
	counts   map[string]int
	failSeg  map[string]bool
	hmgetErr map[string]string // raw error reply of HMGET for the keys that contain the text
	conns    map[net.Conn]struct{}
	gate     chan struct{}
	hello    chan struct{}     // see HangHandshake
	held     chan struct{}     // the gate of the one command that HangOne holds
	closed   chan struct{}     // a value for each close of a client side connection, see ClientClosed
	between  func(name string) // see OnCommand
	entered  chan struct{}
	only     string // when set, garbage applies to this command only
	garbage  string // the reply to SMISMEMBER and EXISTS when set: bytes written as they are
	pong     string // the reply to PING when set
	noCmd    string // the name of a command that the server refuses with an error reply
	noRaw    string // the error reply that noCmd gets, "unknown command" when empty
	slots    string // the reply to CLUSTER SLOTS when set: the stub is then a node of a cluster, see serveCluster
	// slotsOnce is shared by the stubs of a cluster: the reply that the next CLUSTER SLOTS of any of them gets, once.
	slotsOnce *atomic.Pointer[string]
	seq       []string // replies to the next data commands, in order, before anything else
	wg        sync.WaitGroup
	mu        sync.Mutex
	writes    atomic.Int64 // writes of the client side connections, see clientOption
	pageSize  int          // the most members of an SSCAN page, zero means the COUNT of the command
	allow     int          // data commands still answered before the connection is cut, when cutting
	stopOnce  sync.Once
	failed    bool
	oneOnly   bool // see HangOne
	cutting   bool // see CutAfter
	stopping  bool // stop has run: a connection accepted after it is closed at once
}

// txState is the MULTI block of one connection.
type txState struct {
	queued [][]string
	active bool
}

// countingConn counts the writes of the client to the server: one write is one flush of a pipeline.
type countingConn struct {
	net.Conn

	writes *atomic.Int64
	closed chan<- struct{} // optional: gets a value when the client closes the connection
}

// OnCommand makes the server call fn after it served a data command outside a transaction, and when a data command
// is queued inside one (before EXEC runs them): the test removes a key there, between the two commands of a lookup.
func (s *stubServer) OnCommand(fn func(name string)) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.between = fn
}

// CutAfter makes the server answer n more data commands completely and then drop the connection at the next one.
func (s *stubServer) CutAfter(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.cutting, s.allow = true, n
}

// Fail makes the server drop the connection at every command until Heal.
func (s *stubServer) Fail() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.failed = true
}

// FailSegment answers WRONGTYPE for the keys that hold the name.
func (s *stubServer) FailSegment(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.failSeg[name] = true
}

// ClientClosed gets a value each time the client closes one of its connections to the server.
func (s *stubServer) ClientClosed() <-chan struct{} { return s.closed }

// Hang holds every command until Release. The channel gets a value for each command that waits.
func (s *stubServer) Hang() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.gate, s.entered = make(chan struct{}), make(chan struct{}, maxEntered)

	return s.entered
}

// HangOne holds the first data command that arrives until Release and answers every other command at once: one
// command that the store never answers, on a store that is otherwise healthy. The channel gets a value when it is held.
func (s *stubServer) HangOne() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.gate, s.entered, s.oneOnly = make(chan struct{}), make(chan struct{}, maxEntered), true

	return s.entered
}

// HangHandshake holds the HELLO of every connection until ReleaseHandshake: a store that is slow to accept a login.
// The channel gets a value for each HELLO that waits.
func (s *stubServer) HangHandshake() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.hello, s.entered = make(chan struct{}), make(chan struct{}, maxEntered)

	return s.entered
}

// ReleaseHandshake lets the held HELLO commands go on and stops holding.
func (s *stubServer) ReleaseHandshake() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.hello != nil {
		close(s.hello)

		s.hello = nil
	}
}

// Release lets the held commands go on and stops holding.
func (s *stubServer) Release() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.held != nil {
		close(s.held)

		s.held = nil
	}

	if s.gate != nil {
		close(s.gate)

		s.gate = nil
	}
}

// Heal undoes Fail and FailSegment.
func (s *stubServer) Heal() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.failed = false
	s.failSeg = map[string]bool{}
}

// takeOne is the gate that a command waits at: after HangOne only the first command gets one. s.mu is held.
func (s *stubServer) takeOne(gate chan struct{}) chan struct{} {
	if !s.oneOnly || gate == nil {
		return gate
	}

	s.held, s.gate, s.oneOnly = gate, nil, false

	return gate
}

// failHMGet makes HMGET answer the raw error reply for the keys that contain the text, and works for the others.
func (s *stubServer) failHMGet(text, raw string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.hmgetErr == nil {
		s.hmgetErr = map[string]string{}
	}

	s.hmgetErr[text] = raw
}

// healHMGet removes the per-key HMGET errors.
func (s *stubServer) healHMGet() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.hmgetErr = nil
}

// refuse makes the server answer an error reply to the command.
func (s *stubServer) refuse(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.noCmd, s.noRaw = name, ""
}

// refuseWith makes the server answer raw (RESP bytes of an error) to the command.
func (s *stubServer) refuseWith(name, raw string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.noCmd, s.noRaw = name, raw
}

// answer makes the server reply to SMISMEMBER and EXISTS with these bytes.
func (s *stubServer) answer(raw string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.garbage = raw
}

// answerSequence makes the server reply to the next data commands with these bytes, one for each, in order.
func (s *stubServer) answerSequence(raw ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.seq = raw
}

// answerOnly is answer for one command.
func (s *stubServer) answerOnly(name, raw string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.only, s.garbage = name, raw
}

// pongWith makes the server reply to PING with these bytes.
func (s *stubServer) pongWith(raw string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.pong = raw
}

// cutNow tells whether this command is the one that the connection is cut at.
func (s *stubServer) cutNow() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.cutting {
		return false
	}

	if s.allow == 0 {
		return true
	}

	s.allow--

	return false
}

func (s *stubServer) addr() string {
	if s.ln == nil {
		return "127.0.0.1:6379"
	}

	return s.ln.Addr().String()
}

func (s *stubServer) stop() {
	s.stopOnce.Do(func() {
		if s.ln != nil {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = s.ln.Close()
		}

		s.mu.Lock()

		s.stopping = true

		if s.gate != nil {
			close(s.gate)

			s.gate = nil
		}

		if s.held != nil {
			close(s.held)

			s.held = nil
		}

		if s.hello != nil {
			close(s.hello)

			s.hello = nil
		}

		for conn := range s.conns {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()
		}

		s.mu.Unlock()
		s.wg.Wait()
	})
}

func (s *stubServer) accept() {
	defer s.wg.Done()

	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}

		s.mu.Lock()

		if s.stopping {
			// accepted after stop looked at the connections: nobody else would close it
			s.mu.Unlock()

			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()

			return
		}

		s.conns[conn] = struct{}{}
		s.wg.Add(1)
		s.mu.Unlock()

		go s.serve(conn)
	}
}

// command reads one RESP array of bulk strings.
func command(reader *bufio.Reader) ([]string, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return nil, fmt.Errorf("read string: %w", err)
	}

	count, err := strconv.Atoi(strings.TrimSpace(line[1:]))
	if err != nil || count < 0 || count > protoMax {
		return nil, io.ErrUnexpectedEOF
	}

	args := make([]string, 0, count)

	for range count {
		head, headErr := reader.ReadString('\n')
		if headErr != nil {
			return nil, fmt.Errorf("read string: %w", headErr)
		}

		size, sizeErr := strconv.Atoi(strings.TrimSpace(head[1:]))
		if sizeErr != nil || size < 0 || size > protoMax {
			return nil, io.ErrUnexpectedEOF
		}

		buf := make([]byte, size+2)

		_, readErr := io.ReadFull(reader, buf)
		if readErr != nil {
			return nil, fmt.Errorf("read full: %w", readErr)
		}

		args = append(args, string(buf[:size]))
	}

	return args, nil
}

func (s *stubServer) serve(conn net.Conn) {
	defer s.wg.Done()
	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = conn.Close() }() // the stub may have closed it first, there is no test to tell

	reader, writer := bufio.NewReader(conn), bufio.NewWriter(conn)
	block := &txState{}

	for {
		args, err := command(reader)
		if err != nil || len(args) == 0 {
			return
		}

		reply, keep := s.handle(conn, block, args)
		if !keep {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = writer.Flush() // the replies of the commands before the cut were complete

			return
		}

		//nolint:errcheck // best-effort write in test fake server
		_, _ = writer.WriteString(reply)

		if reader.Buffered() == 0 {
			if writer.Flush() != nil {
				return
			}
		}
	}
}

func bulkInts(vals []int) string {
	var out strings.Builder

	_, _ = out.WriteString("*" + strconv.Itoa(len(vals)) + "\r\n")

	for _, val := range vals {
		_, _ = out.WriteString(":" + strconv.Itoa(val) + "\r\n")
	}

	return out.String()
}

func boolInt(flag bool) int {
	if flag {
		return 1
	}

	return 0
}

// hold tells the test that a command arrived and waits while the server is hung.
func hold(entered chan<- struct{}, gate <-chan struct{}) {
	if entered != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
	}

	if gate != nil {
		<-gate
	}
}

// handshake answers the commands that valkey-go sends when it opens a connection. CLIENT is counted by its
// sub-command, so a test can see that client-side caching (CLIENT TRACKING) is off.
func (s *stubServer) handshake(name string, args []string) (string, bool) {
	switch name {
	case "HELLO":
		s.mu.Lock()
		gate, entered := s.hello, s.entered
		s.mu.Unlock()

		if gate != nil {
			hold(entered, gate)
		}

		return "%1\r\n+server\r\n+valkey\r\n", true
	case "CLIENT", "SELECT":
		if name == "CLIENT" && len(args) > 1 {
			s.mu.Lock()
			s.counts["client "+strings.ToLower(args[1])]++
			s.mu.Unlock()
		}

		return replyOK, true
	case "READONLY":
		return replyOK, true
	case "CLUSTER":
		s.mu.Lock()
		slots, once := s.slots, s.slotsOnce
		s.mu.Unlock()

		if once != nil {
			if reply := once.Swap(nil); reply != nil {
				return *reply, true
			}
		}

		if slots != "" {
			return slots, true
		}

		return "-ERR This instance has cluster support disabled\r\n", true // a standalone store
	}

	return "", false
}

// refusal is the error reply of a command that the server refuses: raw, or an unknown command.
func refusal(raw, name string) string {
	if raw != "" {
		return raw
	}

	return "-ERR unknown command '" + name + "'\r\n"
}

// handle returns the reply to a command and false when the connection must be dropped.
func (s *stubServer) handle(conn net.Conn, block *txState, args []string) (string, bool) {
	name := strings.ToUpper(args[0])

	reply, handled := s.handshake(name, args)
	if handled {
		return reply, true
	}

	s.mu.Lock()
	s.counts[strings.ToLower(name)]++
	gate, entered, failed, garbage, noCmd, pong := s.gate, s.entered, s.failed, s.garbage, s.noCmd, s.pong
	noRaw := s.noRaw
	only, between := s.only, s.between
	next := ""

	if len(s.seq) > 0 {
		next, s.seq = s.seq[0], s.seq[1:]
	}

	gate = s.takeOne(gate)
	s.mu.Unlock()

	hold(entered, gate)

	if failed {
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = conn.Close()

		return "", false
	}

	if next != "" {
		return next, true
	}

	if s.cutNow() {
		return "", false // serve flushes the replies before this command, then closes the connection
	}

	if strings.EqualFold(noCmd, name) {
		return refusal(noRaw, name), true
	}

	if inTx, done := s.transactionReply(block, name, args, garbage, only, between); done {
		return inTx, true
	}

	switch name {
	case "PING":
		if pong != "" {
			return pong, true
		}

		return "+PONG\r\n", true
	case cmdSMISMEMBER, cmdEXISTS, "SSCAN", "GET", cmdSCARD, "HMGET":
		data := s.readData(name, args, garbage, only)

		if between != nil {
			between(name)
		}

		return data, true
	}

	return "-ERR unknown command\r\n", true
}

// transactionReply answers MULTI, EXEC and the data commands queued between them.
func (s *stubServer) transactionReply(
	block *txState, name string, args []string, garbage, only string, between func(string),
) (string, bool) {
	switch {
	case name == cmdMULTI:
		block.active, block.queued = true, nil

		return replyOK, true
	case name == cmdEXEC && !block.active:
		return "-ERR EXEC without MULTI\r\n", true
	case name == cmdEXEC:
		queued := block.queued
		block.active, block.queued = false, nil

		if garbage != "" && strings.EqualFold(only, cmdEXEC) {
			return garbage, true
		}

		return s.transact(queued, garbage, only), true
	case block.active && (name == cmdSMISMEMBER || name == cmdEXISTS):
		block.queued = append(block.queued, args)

		if between != nil {
			between(name)
		}

		return "+QUEUED\r\n", true
	}

	return "", false
}

func (s *stubServer) wrongType(key string) bool {
	for seg := range s.failSeg {
		if strings.Contains(key, seg) {
			return true
		}
	}

	return false
}

func (s *stubServer) read(name string, args []string) string {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.wrongType(args[0]) {
		return replyWrongType
	}

	set, isSet := s.sets[args[0]]

	if name == "EXISTS" {
		return ":" + strconv.Itoa(boolInt(isSet || s.keys[args[0]])) + "\r\n"
	}

	vals := make([]int, 0, len(args)-1)
	for _, id := range args[1:] {
		vals = append(vals, boolInt(set[id]))
	}

	return bulkInts(vals)
}

// count returns how many times the server served the command.
func (s *stubServer) count(name string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.counts[name]
}

// setMembers stores a set, and one key for each id of keysPrefix when it is not empty.
func (s *stubServer) setMembers(key string, ids ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.sets[key] = map[string]bool{}
	delete(s.sorted, key)

	for _, id := range ids {
		s.sets[key][id] = true
	}
}

func (s *stubServer) setKey(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.keys[key] = true
}

func (c *countingConn) Close() error {
	if c.closed != nil {
		select {
		case c.closed <- struct{}{}:
		default:
		}
	}

	err := c.Conn.Close()
	if err != nil {
		return fmt.Errorf("close: %w", err)
	}

	return nil
}

func (c *countingConn) Write(buf []byte) (int, error) {
	c.writes.Add(1)

	got, err := c.Conn.Write(buf)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

// clientOption is the valkey-go options for the server, counting the writes of every connection.
func (s *stubServer) clientOption() *valkey.ClientOption {
	return &valkey.ClientOption{
		InitAddress:  []string{s.addr()},
		DisableCache: true,
		DisableRetry: true,
		// one connection: the setup writes of the lazily opened connections of a multiplex would count as calls
		PipelineMultiplex: -1,
		DialCtxFn: func(ctx context.Context, addr string, dialer *net.Dialer, _ *tls.Config) (net.Conn, error) {
			if s.ln == nil {
				return s.dialInMemory(ctx)
			}

			conn, err := dialer.DialContext(ctx, "tcp", addr)
			if err != nil {
				return nil, fmt.Errorf("dial context: %w", err)
			}

			return &countingConn{Conn: conn, writes: &s.writes, closed: s.closed}, nil
		},
	}
}

func (s *stubServer) dialInMemory(ctx context.Context) (net.Conn, error) {
	err := ctx.Err()
	if err != nil {
		return nil, fmt.Errorf("dial context: %w", err)
	}

	clientConn, serverConn := net.Pipe()

	s.mu.Lock()
	if s.stopping {
		s.mu.Unlock()

		//nolint:errcheck // best-effort cleanup in test teardown
		_ = clientConn.Close()
		//nolint:errcheck // best-effort cleanup in test teardown
		_ = serverConn.Close()

		return nil, io.EOF
	}

	s.conns[serverConn] = struct{}{}
	s.wg.Add(1)
	s.mu.Unlock()

	go s.serve(serverConn)

	return &countingConn{Conn: clientConn, writes: &s.writes, closed: s.closed}, nil
}

// get answers GET from the string keys: a bulk string, or nil for a missing key.
func (s *stubServer) get(key string) string {
	s.mu.Lock()
	defer s.mu.Unlock()

	val, ok := s.values[key]
	if !ok {
		return "$-1\r\n"
	}

	return "$" + strconv.Itoa(len(val)) + "\r\n" + val + "\r\n"
}

// sscan answers one SSCAN page over the sorted members of a set: the cursor is an index.
func (s *stubServer) sscan(args []string) string {
	s.mu.Lock()
	defer s.mu.Unlock()

	members, ok := s.sorted[args[0]]
	if !ok {
		members = make([]string, 0, len(s.sets[args[0]]))
		for member := range s.sets[args[0]] {
			members = append(members, member)
		}

		slices.Sort(members)

		s.sorted[args[0]] = members
	}

	page := s.pageSize
	if page == 0 {
		//nolint:errcheck // test fake parses controlled numeric arg
		page, _ = strconv.Atoi(args[3]) // SSCAN key cursor COUNT n
	}

	//nolint:errcheck // test fake parses controlled numeric arg
	start, _ := strconv.Atoi(args[1])
	end := min(start+page, len(members))
	next := "0"

	if end < len(members) {
		next = strconv.Itoa(end)
	}

	var out strings.Builder

	_, _ = out.WriteString(
		"*2\r\n$" + strconv.Itoa(len(next)) + "\r\n" + next + "\r\n*" + strconv.Itoa(end-start) + "\r\n",
	)

	for _, member := range members[start:end] {
		_, _ = out.WriteString("$" + strconv.Itoa(len(member)) + "\r\n" + member + "\r\n")
	}

	return out.String()
}

// seed writes a set (none when ids is empty, as in a real server) and bumps the version key of the segment.
func (s *stubServer) seed(name string, ids []string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	key := "seg:{" + name + "}"
	delete(s.sets, key)
	delete(s.sorted, key)

	if len(ids) > 0 {
		s.sets[key] = map[string]bool{}
		for _, id := range ids {
			s.sets[key][id] = true
		}

		sorted := slices.Clone(ids)
		slices.Sort(sorted)
		s.sorted[key] = slices.Compact(sorted) // sorted ahead of the first page, which has a short deadline
	}

	s.values["seg:"+name+":version"] = "v" + strconv.Itoa(len(s.counts)+int(s.writes.Add(1)))
}

// readData answers SSCAN and GET, or the garbage when it is aimed at the command.
func (s *stubServer) readData(name string, args []string, garbage, only string) string {
	switch {
	case garbage != "" && (only == "" || strings.EqualFold(only, name)):
		return garbage
	case name == nameGet:
		return s.get(args[1])
	case name == "SSCAN":
		return s.sscan(args[1:])
	case name == cmdSCARD:
		return s.scard(args[1])
	case name == "HMGET":
		return s.hmget(args[1:])
	default:
		return s.read(name, args[1:])
	}
}

// scard answers SCARD: the number of members, 0 for a key that does not exist.
func (s *stubServer) scard(key string) string {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.wrongType(key) {
		return replyWrongType
	}

	return ":" + strconv.Itoa(len(s.sets[key])) + "\r\n"
}

// removeSet deletes a set, as an expiry does.
func (s *stubServer) removeSet(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.sets, key)
	delete(s.sorted, key)
}

// transact runs the queued commands of EXEC and returns the array of their replies.
func (s *stubServer) transact(queued [][]string, garbage, only string) string {
	var out strings.Builder

	_, _ = out.WriteString("*" + strconv.Itoa(len(queued)) + "\r\n")

	for _, args := range queued {
		_, _ = out.WriteString(s.readData(strings.ToUpper(args[0]), args, garbage, only))
	}

	return out.String()
}

func initStubServer(tb testing.TB, ln net.Listener) *stubServer {
	tb.Helper()

	srv := &stubServer{
		ln:      ln,
		sets:    map[string]map[string]bool{},
		values:  map[string]string{},
		hashes:  map[string]map[string]string{},
		sorted:  map[string][]string{},
		keys:    map[string]bool{},
		counts:  map[string]int{},
		failSeg: map[string]bool{},
		conns:   map[net.Conn]struct{}{},
		closed:  make(chan struct{}, maxEntered),
	}

	tb.Cleanup(srv.stop)

	return srv
}

func newStubServer(tb testing.TB) *stubServer {
	tb.Helper()

	lc := net.ListenConfig{}
	ln, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(tb, err)

	srv := initStubServer(tb, ln)
	srv.wg.Add(1)

	go srv.accept()

	return srv
}

// newInMemoryStubServer starts a stub without a TCP listener for tests that dial through [net.Pipe], avoiding OS
// sockets so callers can run inside a [testing/synctest] bubble.
func newInMemoryStubServer(tb testing.TB) *stubServer {
	tb.Helper()

	return initStubServer(tb, nil)
}

// addMember adds one member to a set.
func (s *stubServer) addMember(key, id string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.sets[key] == nil {
		s.sets[key] = map[string]bool{}
	}

	s.sets[key][id] = true
	delete(s.sorted, key)
}

// removeMember removes one member of a set; the set stays.
func (s *stubServer) removeMember(key, id string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.sets[key], id)
	delete(s.sorted, key)
}

// removeKey deletes a string key.
func (s *stubServer) removeKey(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.keys, key)
}

// serveCluster makes the stubs one shard of a cluster: the first is the primary of every slot and the others are its
// replicas. The reply of each to CLUSTER SLOTS names them all, so a valkey-go client that dials the primary opens a
// cluster client with the replicas as read nodes.
func serveCluster(tb testing.TB, primary *stubServer, replicas ...*stubServer) {
	tb.Helper()

	nodes := append([]*stubServer{primary}, replicas...)
	parts := make([]string, 0, 1+len(nodes))
	parts = append(parts, "*1\r\n*"+strconv.Itoa(2+len(nodes))+"\r\n:0\r\n:16383\r\n")

	for _, node := range nodes {
		host, port, err := net.SplitHostPort(node.addr())
		require.NoError(tb, err)

		parts = append(parts,
			"*4\r\n$"+strconv.Itoa(len(host))+"\r\n"+host+"\r\n:"+port+"\r\n$2\r\nid\r\n*0\r\n")
	}

	reply := strings.Join(parts, "")

	for _, node := range nodes {
		node.mu.Lock()
		node.slots = reply
		node.mu.Unlock()
	}
}

// hmget answers HMGET key field...: one bulk string for each field the hash has, nil for the others.
func (s *stubServer) hmget(args []string) string {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.wrongType(args[0]) {
		return replyWrongType
	}

	for text, raw := range s.hmgetErr {
		if strings.Contains(args[0], text) {
			return raw
		}
	}

	var out strings.Builder

	_, _ = out.WriteString("*" + strconv.Itoa(len(args)-1) + "\r\n")

	for _, field := range args[1:] {
		val, ok := s.hashes[args[0]][field]
		if !ok {
			_, _ = out.WriteString("$-1\r\n")

			continue
		}

		_, _ = out.WriteString("$" + strconv.Itoa(len(val)) + "\r\n" + val + "\r\n")
	}

	return out.String()
}

// setHash replaces a hash with the given names and values.
func (s *stubServer) setHash(key string, pairs ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	hash := map[string]string{}
	for i := 0; i+1 < len(pairs); i += 2 {
		hash[pairs[i]] = pairs[i+1]
	}

	s.hashes[key] = hash
}

// removeHash deletes a hash.
func (s *stubServer) removeHash(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.hashes, key)
}
