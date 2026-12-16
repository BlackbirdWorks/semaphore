// Package valkeyfake is an in-process RESP server with the commands that write and read the usage counters:
// HINCRBY, SET (EX, EXAT), GET, EXISTS, EXPIREAT, PERSIST, ZADD GT, ZREMRANGEBYSCORE, HMGET, HSCAN, ZMSCORE, ZSCAN,
// ZSCORE, ZRANK, ZCOUNT, ZRANGE (by index) and ZRANGEBYSCORE. It keeps
// the semantics of the real commands for the shapes the exporter and the reader send; the docker tests are the
// judge against a real server.
package valkeyfake

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
)

const (
	// replyOK is the simple string reply OK.
	replyOK = "+OK\r\n"
	// argsHeader is the number of leading arguments before the fields of a reply: the command and the key.
	argsHeader = 2
	// pairSize is the number of array elements of one member with its value.
	pairSize = 2
	// crlfLen is the length of the line end that follows a RESP bulk string.
	crlfLen = 2
)

const (
	cmdExec    = "EXEC"
	cmdDiscard = "DISCARD"
	cmdSet     = "SET"
)

var errProtocol = errors.New("not a command")

// Fault is what the fake does to the next data command it receives.
type Fault int

// The faults.
const (
	// FaultNone answers normally.
	FaultNone Fault = iota
	// FaultError answers -ERR boom.
	FaultError
	// FaultClose closes the connection without an answer.
	FaultClose
	// FaultHang reads and never answers.
	FaultHang
	// FaultReply answers the error text set by InjectReply.
	FaultReply
)

// ScanPage is how many elements a scan returns before it hands out a cursor: small, so that tests walk several pages.
const ScanPage = 3

type entry struct {
	hash     map[string]int64
	zset     map[string]int64
	text     string
	expireAt int64
}

// Store is a loopback server.
type Store struct {
	listener  net.Listener
	done      chan struct{}
	data      map[string]*entry
	conns     map[net.Conn]struct{}
	connsMove chan struct{}
	now       func() time.Time
	before    map[string]func()
	reply     string
	// role is what ROLE answers: "master" or "slave".
	role string
	log  []string
	// rejectAll answers every command but PING with this error reply text, empty for none.
	rejectAll string
	// multiFaults are the refusals of MULTI itself, the first one due first.
	multiFaults []queueFault
	// denied holds the commands that the fake refuses like an ACL does, with the error reply text of each.
	denied map[string]string
	// execDenied holds the commands that the fake refuses only when EXEC runs them, with the error reply text of each.
	execDenied map[string]string
	// execFaults are the lost answers of EXEC, the first one due first.
	execFaults []execFault
	// queueFaults are the refusals of commands at the time they are queued in MULTI, the first one due first.
	queueFaults []queueFault
	wg          sync.WaitGroup
	closeOnce   sync.Once
	pingFault   bool
	mu          sync.Mutex
	nextErr     Fault
	skip        int
	served      int
	// noteWrites counts the SETs of the retentions note, which are not in the log.
	noteWrites int
}

// execFault is an EXEC whose answer is lost: the connection closes without a reply, after the queue ran or not.
type execFault struct {
	skip  int
	apply bool
}

type queueFault struct {
	text string
	skip int
}

// transaction is the MULTI block of one connection.
type transaction struct {
	queue   [][]string
	active  bool
	aborted bool
}

// Start runs a store until the end of the test. now is the clock that EXPIREAT compares with.
func Start(tb testing.TB, now func() time.Time) *Store {
	tb.Helper()

	store, err := New(tb.Context(), now)
	require.NoError(tb, err)
	tb.Cleanup(store.Close)

	return store
}

// New runs a store; stop it with [Store.Close]. For examples, which have no [testing.TB].
func New(ctx context.Context, now func() time.Time) (*Store, error) {
	listener, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("valkeyfake: %w", err)
	}

	store := &Store{
		listener: listener, done: make(chan struct{}), now: now,
		data: map[string]*entry{}, conns: map[net.Conn]struct{}{}, connsMove: make(chan struct{}),
	}

	store.wg.Go(store.accept)

	return store, nil
}

// Close stops the store and its connections; a second call does nothing.
func (s *Store) Close() {
	s.closeOnce.Do(s.stop)
}

// WaitOpenConns returns once exactly want client connections are open, or with the error of ctx. It waits on the
// connections coming and going, not on a timer: bound it with a context that has a timeout.
func (s *Store) WaitOpenConns(ctx context.Context, want int) error {
	for {
		open, moved := s.openConns()
		if open == want {
			return nil
		}

		select {
		case <-moved:
		case <-ctx.Done():
			return fmt.Errorf("%d client connections are open, want %d: %w", open, want, ctx.Err())
		}
	}
}

// Addr is the host:port of the store.
func (s *Store) Addr() string { return s.listener.Addr().String() }

// Inject makes the data command after skip others do what the fault says.
func (s *Store) Inject(next Fault, skip int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.nextErr, s.skip, s.pingFault = next, skip, false
}

// InjectPingReply makes the next PING (and no data command) answer the error reply text. A PING otherwise always
// answers PONG, never consumes a fault and is not logged: valkey-go sends one by itself after an idle second.
func (s *Store) InjectPingReply(text string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.nextErr, s.skip, s.reply, s.pingFault = FaultReply, 0, text, true
}

// InjectReply makes the data command after skip others answer the error reply text (for example
// "NOPERM no permissions to access the 'k' key"): the text is sent as it is, after a minus sign.
func (s *Store) InjectReply(text string, skip int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.nextErr, s.skip, s.reply, s.pingFault = FaultReply, skip, text, false
}

// InjectQueueReply makes the command after skip others, queued inside MULTI, answer the error reply text at once (for
// example "NOPERM no permissions to run the 'hincrby' command"): the transaction is then discarded by EXEC with
// EXECABORT and nothing in it is applied, as a server does. Each call adds one refusal; they apply in the order of the
// calls, one for each transaction.
func (s *Store) InjectQueueReply(text string, skip int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.queueFaults = append(s.queueFaults, queueFault{text: text, skip: skip})
}

// InjectMultiReply makes the MULTI after skip others answer the error reply text (for example "NOPERM no permissions to
// run the 'multi' command"): no transaction opens, so the commands that follow run at once and EXEC answers "ERR EXEC
// without MULTI", as a server does when an ACL refuses MULTI only. Each call adds one refusal, due in the order of the
// calls.
func (s *Store) InjectMultiReply(text string, skip int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.multiFaults = append(s.multiFaults, queueFault{text: text, skip: skip})
}

// Pending is the number of injected faults (queue replies, MULTI refusals, lost answers) that no command has used yet:
// a test that injects a fault asserts it is zero, so that a fault that never fired cannot pass for one that did.
func (s *Store) Pending() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.queueFaults) + len(s.multiFaults) + len(s.execFaults)
}

// InjectLostExec makes the EXEC after skip others lose its answer: the connection closes without a reply. The fault
// fires on exactly that EXEC and always loses its answer, also for a transaction that the server discards (then
// nothing is applied). With apply
// the server ran the queued commands first (the transaction was applied and the client cannot know); without it the
// server never ran them. Each call adds one fault, due in the order of the calls.
func (s *Store) InjectLostExec(apply bool, skip int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.execFaults = append(s.execFaults, execFault{skip: skip, apply: apply})
}

// Deny makes every later call of the commands (names in any case) answer the error reply text, like a user whose ACL
// does not allow them (for example "NOPERM User u has no permissions to run the 'set' command"). Inside MULTI the
// refusal is given when the command is queued and EXEC then discards the transaction with EXECABORT, as a server does.
// Allow lifts it.
func (s *Store) Deny(text string, commands ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.denied == nil {
		s.denied = map[string]string{}
	}

	for _, name := range commands {
		s.denied[strings.ToUpper(name)] = text
	}
}

// DenyAtExec is Deny for a server that checks the ACL when EXEC runs a command, not when it is queued: the commands
// queue, EXEC runs the others, and the reply of a refused one inside the EXEC array is the error reply text.
// Allow lifts it.
func (s *Store) DenyAtExec(text string, commands ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.execDenied == nil {
		s.execDenied = map[string]string{}
	}

	for _, name := range commands {
		s.execDenied[strings.ToUpper(name)] = text
	}
}

// Allow lifts the refusal that Deny and DenyAtExec set for the commands.
func (s *Store) Allow(commands ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, name := range commands {
		delete(s.denied, strings.ToUpper(name))
		delete(s.execDenied, strings.ToUpper(name))
	}
}

// RejectAll makes every command except the ones that set a connection up (HELLO, CLIENT, SELECT, AUTH, PING) answer the
// error reply text (for example "WRONGPASS invalid username-password pair or user is disabled.") until RejectAll("")
// ends it: a server that refuses the login of the client. Nothing is applied while it lasts.
func (s *Store) RejectAll(text string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.rejectAll = text
}

// SetRole makes the store answer ROLE as a "master" (the default) or as a "slave" (a replica). ROLE is not logged and
// takes no injected fault: it is a question about the server, not a command of a test.
func (s *Store) SetRole(role string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.role = role
}

// isHandshake is a command that sets the connection up: RejectAll leaves it alone so that a client can connect.
func isHandshake(name string) bool {
	switch name {
	case "PING", "HELLO", "CLIENT", "SELECT", "AUTH":
		return true
	}

	return false
}

// Before makes hook run before every execution of the command (an upper case name such as ZRANGE), outside the lock
// of the store, so that the hook can change the data with [Store.PutMember] and [Store.DropMember]: a write that lands
// between two round trips of a reader. A nil hook removes it. The hook runs on the goroutine of the connection.
func (s *Store) Before(command string, hook func()) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if hook == nil {
		delete(s.before, command)

		return
	}

	if s.before == nil {
		s.before = map[string]func(){}
	}

	s.before[command] = hook
}

// PutMember sets the score of a member of the sorted set at key, as a write of another client does.
func (s *Store) PutMember(key, member string, score int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	held := s.get(key)
	if held.zset == nil {
		held.zset = map[string]int64{}
	}

	held.zset[member] = score
}

// DropMember removes a member from the sorted set at key.
func (s *Store) DropMember(key, member string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if held := s.data[key]; held != nil {
		delete(held.zset, member)
	}
}

// Commands is the log of the data commands, one line each.
func (s *Store) Commands() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.log)
}

// Served is the number of sorted set members that the range commands (ZRANGE, ZRANGEBYSCORE) have sent so far: the
// payload a reader makes the server ship, whatever the size of the set.
func (s *Store) Served() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.served
}

// Keys is the number of keys held.
func (s *Store) Keys() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.data)
}

// Entry is what a key holds: a hash, a sorted set (member to score) or a string, and its expiry (Unix seconds, zero for
// none).
type Entry struct {
	Hash     map[string]int64
	ZSet     map[string]int64
	Text     string
	ExpireAt int64
}

// RetentionNoteWrites is the number of SETs of the retentions note of the usage exporter that the server has received.
func (s *Store) RetentionNoteWrites() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.noteWrites
}

// Snapshot is a copy of every key held.
func (s *Store) Snapshot() map[string]Entry {
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make(map[string]Entry, len(s.data))

	for key, held := range s.data {
		copied := Entry{ExpireAt: held.expireAt, Text: held.text}

		if held.hash != nil {
			copied.Hash = maps.Clone(held.hash)
		}

		if held.zset != nil {
			copied.ZSet = maps.Clone(held.zset)
		}

		out[key] = copied
	}

	return out
}

// Hash is a copy of the hash at the key and its expiry (Unix seconds, zero for none); nil when there is no such hash.
func (s *Store) Hash(key string) (map[string]int64, int64) {
	s.mu.Lock()
	defer s.mu.Unlock()

	held := s.data[key]
	if held == nil || held.hash == nil {
		return nil, 0
	}

	out := make(map[string]int64, len(held.hash))
	maps.Copy(out, held.hash)

	return out, held.expireAt
}

func (s *Store) rejection() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.rejectAll
}

func (s *Store) stop() {
	close(s.done)

	_ = s.listener.Close()

	s.mu.Lock()
	for conn := range s.conns {
		_ = conn.Close()
	}
	s.mu.Unlock()

	s.wg.Wait()
}

// runBefore runs the hook of the command, outside the lock.
func (s *Store) runBefore(name string) {
	s.mu.Lock()
	hook := s.before[name]
	s.mu.Unlock()

	if hook != nil {
		hook()
	}
}

func (s *Store) accept() {
	for {
		conn, err := s.listener.Accept()
		if err != nil {
			return
		}

		s.track(conn, true)

		s.wg.Go(func() { s.serve(conn) })
	}
}

// track records that a client connection came or went and wakes the waiters of [Store.WaitOpenConns].
func (s *Store) track(conn net.Conn, open bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if open {
		s.conns[conn] = struct{}{}
	} else {
		delete(s.conns, conn)
	}

	close(s.connsMove)
	s.connsMove = make(chan struct{})
}

// openConns is the number of open client connections and a channel that is closed when it changes.
func (s *Store) openConns() (int, <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return len(s.conns), s.connsMove
}

func (s *Store) serve(conn net.Conn) {
	defer s.track(conn, false)
	defer conn.Close()

	reader := bufio.NewReader(conn)
	block := &transaction{}

	for {
		args, err := readCommand(reader)
		if err != nil {
			return
		}

		reply, keep := s.dispatch(block, args)
		if !keep {
			return
		}

		_, err = io.WriteString(conn, reply)
		if err != nil {
			return
		}
	}
}

func (s *Store) dispatch(block *transaction, args []string) (string, bool) {
	name := strings.ToUpper(args[0])

	if text := s.rejection(); text != "" && !isHandshake(name) {
		return "-" + text + "\r\n", true
	}

	if text, denied := s.denial(name); denied && !isHandshake(name) {
		if block.active && name != cmdExec && name != cmdDiscard {
			block.aborted = true
		}

		return "-" + text + "\r\n", true
	}

	if name == "MULTI" || name == cmdExec || name == cmdDiscard || block.active {
		return s.transact(block, name, args)
	}

	return s.run(name, args)
}

// transact handles the commands of a MULTI block: it queues, and EXEC runs the queue and answers an array.
func (s *Store) transact(block *transaction, name string, args []string) (string, bool) {
	switch name {
	case "MULTI":
		if text, refused := s.refuseMulti(); refused {
			return "-" + text + "\r\n", true
		}

		block.active = true

		return replyOK, true
	case cmdDiscard:
		*block = transaction{}

		return replyOK, true
	case cmdExec:
		if !block.active {
			return "-ERR EXEC without MULTI\r\n", true
		}

		return s.exec(block)
	}

	if refused, text := s.refuseQueued(block); refused {
		block.aborted = true

		return "-" + text + "\r\n", true
	}

	block.queue = append(block.queue, args)

	return "+QUEUED\r\n", true
}

func (s *Store) refuseMulti() (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.multiFaults) == 0 {
		return "", false
	}

	due := &s.multiFaults[0]
	if due.skip > 0 {
		due.skip--

		return "", false
	}

	text := due.text
	s.multiFaults = s.multiFaults[1:]

	return text, true
}

func (s *Store) refuseQueued(block *transaction) (bool, string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.queueFaults) == 0 || block.aborted {
		return false, ""
	}

	due := &s.queueFaults[0]
	if due.skip > 0 {
		due.skip--

		return false, ""
	}

	text := due.text
	s.queueFaults = s.queueFaults[1:]

	return true, text
}

// lostExec returns the lost-answer fault that is due for this EXEC, if one is.
func (s *Store) lostExec() (execFault, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.execFaults) == 0 {
		return execFault{}, false
	}

	due := &s.execFaults[0]
	if due.skip > 0 {
		due.skip--

		return execFault{}, false
	}

	fault := *due
	s.execFaults = s.execFaults[1:]

	return fault, true
}

func (s *Store) exec(block *transaction) (string, bool) {
	queued, aborted := block.queue, block.aborted
	*block = transaction{}

	if lost, due := s.lostExec(); due {
		// the answer is lost, also for a transaction that the server discards: nothing is applied then
		if lost.apply && !aborted {
			// the same execution as an answered EXEC (refusals at EXEC included); only the reply is dropped
			s.execQueued(queued)
		}

		return "", false
	}

	if aborted {
		return "-EXECABORT Transaction discarded because of previous errors.\r\n", true
	}

	return s.execQueued(queued)
}

// execQueued runs the queued commands of an EXEC and returns the array reply: a command refused at EXEC answers its
// refusal inside the array and does not run.
func (s *Store) execQueued(queued [][]string) (string, bool) {
	var out strings.Builder

	fmt.Fprintf(&out, "*%d\r\n", len(queued))

	for _, args := range queued {
		if text, refused := s.execDenial(strings.ToUpper(args[0])); refused {
			_, _ = out.WriteString("-" + text + "\r\n")

			continue
		}

		reply, keep := s.run(strings.ToUpper(args[0]), args)
		if !keep {
			return "", false
		}

		_, _ = out.WriteString(reply)
	}

	return out.String(), true
}

func (s *Store) run(name string, args []string) (string, bool) {
	switch name {
	case "HELLO":
		if len(args) > 1 && args[1] == "2" {
			return "*2\r\n$6\r\nserver\r\n$6\r\nvalkey\r\n", true
		}

		return "%1\r\n+server\r\n+valkey\r\n", true
	case "CLIENT", "SELECT", "AUTH":
		return replyOK, true
	case "CLUSTER":
		return "-ERR This instance has cluster support disabled\r\n", true
	case "PING":
		return s.ping()
	case "ROLE":
		return s.roleReply(), true
	}

	s.runBefore(name)

	reply := s.step(name, args)
	if reply.hang {
		<-s.done

		return "", false
	}

	return reply.text, reply.send
}

// isRetentionNote reports the SET of the retentions note of the usage exporter.
func isRetentionNote(name string, args []string) bool {
	return name == cmdSet && len(args) > 1 && strings.HasSuffix(args[1], ":v1:retention")
}

// step logs the command and answers it, with the lock held for the whole step.
func (s *Store) step(name string, args []string) faultReply {
	s.mu.Lock()
	defer s.mu.Unlock()

	if isRetentionNote(name, args) {
		// the note that the usage exporter writes once for a connection is no part of a flush: it is neither logged
		// nor faulted, so that the faults and the command lists of a test keep their place; they are counted apart
		s.noteWrites++

		return faultReply{text: s.applySafely(name, args), send: true}
	}

	s.log = append(s.log, strings.Join(args, " "))

	if !s.pingFault {
		reply, handled := s.fault()
		if handled {
			return reply
		}
	}

	return faultReply{text: s.applySafely(name, args), send: true}
}

// applySafely is apply for bytes from a client that the stub does not know to be well formed: a command with fewer
// arguments than its handler reads, or arguments of a shape that it does not expect, is answered with an error as a
// server answers it, and the connection stays up; a panic in the goroutine of a connection would end the whole test
// binary.
func (s *Store) applySafely(name string, args []string) string {
	reply := "-ERR wrong number of arguments for '" + strings.ToLower(name) + "' command\r\n"

	// a command with fewer arguments than its handler reads is refused before the handler can change any state
	if len(args) < minArgs(name) {
		return reply
	}

	func() {
		defer func() { _ = recover() }()

		reply = s.apply(name, args)
	}()

	return reply
}

// minArgs is the fewest words (the command included) that the command of the stub takes, as a server counts them.
func minArgs(name string) int {
	switch name {
	case "GET", "EXISTS", "PERSIST":
		return wordsWithKey
	case cmdSet, "EXPIREAT", "HMGET", "HSCAN", "ZMSCORE", "ZSCAN", "ZSCORE", "ZRANK":
		return wordsWithKey + 1
	case "HINCRBY", "ZADD", "ZREMRANGEBYSCORE", "ZRANGEBYSCORE", "ZRANGE", "ZCOUNT":
		return wordsWithKey + wordsWithKey
	default:
		return 1
	}
}

// wordsWithKey is the words of a command that takes a key and nothing else: the command and the key.
const wordsWithKey = 2

func (s *Store) roleReply() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.role == "slave" {
		return "*5\r\n$5\r\nslave\r\n$9\r\n127.0.0.1\r\n:6379\r\n$9\r\nconnected\r\n:0\r\n"
	}

	return "*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n"
}

// ping answers PONG, unless [Store.InjectPingReply] asked for an error reply. A PING is not logged.
func (s *Store) ping() (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.pingFault {
		reply, handled := s.fault()
		if handled {
			s.pingFault = false

			return reply.text, reply.send
		}
	}

	return "+PONG\r\n", true
}

func (s *Store) get(key string) *entry {
	held := s.data[key]
	if held == nil {
		held = &entry{}
		s.data[key] = held
	}

	return held
}

func (s *Store) apply(name string, args []string) string {
	switch name {
	case "HINCRBY":
		return s.hincrby(args)
	case cmdSet:
		return s.set(args)
	case "EXISTS":
		return s.exists(args)
	case "EXPIREAT":
		return s.expireat(args)
	case "PERSIST":
		return s.persist(args)
	case "ZADD":
		return s.zadd(args)
	case "ZREMRANGEBYSCORE":
		return s.zremrange(args)
	case "HMGET":
		return s.hmget(args)
	case "HSCAN":
		return s.hscan(args)
	case "ZMSCORE":
		return s.zmscore(args)
	case "ZSCAN":
		return s.zscan(args)
	case "ZRANGEBYSCORE":
		return s.zrangebyscore(args)
	}

	return s.applyRanked(name, args)
}

// applyRanked is apply for the sorted set reads by rank and score.
func (s *Store) applyRanked(name string, args []string) string {
	switch name {
	case "GET":
		return s.text(args)
	case "ZRANGE":
		return s.zrange(args)
	case "ZSCORE":
		return s.zscore(args)
	case "ZRANK":
		return s.zrank(args)
	case "ZCOUNT":
		return s.zcount(args)
	}

	return "-ERR unknown command\r\n"
}

func integer(n int) string { return ":" + strconv.Itoa(n) + "\r\n" }

func bulk(s string) string { return "$" + strconv.Itoa(len(s)) + "\r\n" + s + "\r\n" }

func (s *Store) hincrby(args []string) string {
	held := s.get(args[1])
	if held.hash == nil {
		held.hash = map[string]int64{}
	}

	n, _ := strconv.ParseInt(args[3], 10, 64)
	held.hash[args[2]] += n

	return ":" + strconv.FormatInt(held.hash[args[2]], 10) + "\r\n"
}

// zeroReply is the integer 0.
const zeroReply = ":0\r\n"

// oneReply is the integer 1.
const oneReply = ":1\r\n"

// set is SET key value [EX seconds | EXAT unix-seconds]: the options that the exporter sends.
func (s *Store) set(args []string) string {
	held := s.get(args[1])
	held.text = args[2]
	held.expireAt = 0

	for i := 3; i+1 < len(args); i += 2 {
		amount, _ := strconv.ParseInt(args[i+1], 10, 64)

		switch strings.ToUpper(args[i]) {
		case "EX":
			held.expireAt = s.now().Unix() + amount
		case "EXAT":
			held.expireAt = amount
		default:
			return "-ERR the fake takes SET with EX or EXAT only\r\n"
		}
	}

	return replyOK
}

// text is GET key: the string of the key, or the nil reply when there is none or it expired.
func (s *Store) text(args []string) string {
	held, ok := s.data[args[1]]
	if !ok {
		return "$-1\r\n"
	}

	if held.expireAt != 0 && held.expireAt <= s.now().Unix() {
		delete(s.data, args[1])

		return "$-1\r\n"
	}

	return bulk(held.text)
}

// exists is EXISTS key, for one key: a key past its expiry is gone, as on a real server.
func (s *Store) exists(args []string) string {
	held, ok := s.data[args[1]]
	if !ok {
		return zeroReply
	}

	if held.expireAt != 0 && held.expireAt <= s.now().Unix() {
		delete(s.data, args[1])

		return zeroReply
	}

	return oneReply
}

func (s *Store) expireat(args []string) string {
	held, ok := s.data[args[1]]
	if !ok {
		return zeroReply
	}

	held.expireAt, _ = strconv.ParseInt(args[2], 10, 64)
	if held.expireAt <= s.now().Unix() {
		delete(s.data, args[1]) // a time in the past deletes the key, as on a real server
	}

	return oneReply
}

func (s *Store) persist(args []string) string {
	held, ok := s.data[args[1]]
	if !ok || held.expireAt == 0 {
		return zeroReply
	}

	held.expireAt = 0

	return oneReply
}

func (s *Store) zadd(args []string) string {
	if !strings.EqualFold(args[2], "GT") {
		return "-ERR the fake takes ZADD GT only\r\n"
	}

	held := s.get(args[1])
	if held.zset == nil {
		held.zset = map[string]int64{}
	}

	added := 0

	for i := 3; i+1 < len(args); i += 2 {
		score, _ := strconv.ParseInt(args[i], 10, 64)

		old, exists := held.zset[args[i+1]]
		if !exists {
			added++
		}

		if !exists || score > old {
			held.zset[args[i+1]] = score
		}
	}

	return integer(added)
}

func (s *Store) zremrange(args []string) string {
	held, ok := s.data[args[1]]
	if !ok {
		return zeroReply
	}

	if args[2] != "-inf" || !strings.HasPrefix(args[3], "(") {
		return "-ERR the fake takes -inf and an exclusive bound only\r\n"
	}

	limit, _ := strconv.ParseInt(args[3][1:], 10, 64)
	removed := 0

	for member, score := range held.zset {
		if score < limit {
			delete(held.zset, member)

			removed++
		}
	}

	if len(held.zset) == 0 {
		delete(s.data, args[1]) // an empty sorted set is no key
	}

	return integer(removed)
}

func (s *Store) hmget(args []string) string {
	held := s.data[args[1]]

	var out strings.Builder

	_, _ = out.WriteString("*" + strconv.Itoa(len(args)-argsHeader) + "\r\n")

	for _, field := range args[2:] {
		if held == nil {
			_, _ = out.WriteString("_\r\n")

			continue
		}

		count, ok := held.hash[field]
		if !ok {
			_, _ = out.WriteString("_\r\n")

			continue
		}

		_, _ = out.WriteString(bulk(strconv.FormatInt(count, 10)))
	}

	return out.String()
}

// scanReply pages the sorted members: the cursor is the index of the next member.
func scanReply(args, members []string, value func(string) string) string {
	cursor, _ := strconv.Atoi(args[2])
	end := min(cursor+ScanPage, len(members))
	next := end

	if end >= len(members) {
		next = 0
	}

	var out strings.Builder

	_, _ = out.WriteString("*2\r\n" + bulk(strconv.Itoa(next)) + "*" + strconv.Itoa(pairSize*(end-cursor)) + "\r\n")

	for _, member := range members[min(cursor, len(members)):end] {
		_, _ = out.WriteString(bulk(member) + bulk(value(member)))
	}

	return out.String()
}

func (s *Store) hscan(args []string) string {
	held := s.data[args[1]]
	if held == nil {
		return "*2\r\n" + bulk("0") + "*0\r\n"
	}

	members := make([]string, 0, len(held.hash))
	for member := range held.hash {
		members = append(members, member)
	}

	slices.Sort(members)

	return scanReply(args, members, func(m string) string { return strconv.FormatInt(held.hash[m], 10) })
}

func (s *Store) zscan(args []string) string {
	held := s.data[args[1]]
	if held == nil {
		return "*2\r\n" + bulk("0") + "*0\r\n"
	}

	members := make([]string, 0, len(held.zset))
	for member := range held.zset {
		members = append(members, member)
	}

	slices.Sort(members)

	return scanReply(args, members, func(m string) string { return strconv.FormatInt(held.zset[m], 10) })
}

func (s *Store) zmscore(args []string) string {
	held := s.data[args[1]]

	var out strings.Builder

	_, _ = out.WriteString("*" + strconv.Itoa(len(args)-argsHeader) + "\r\n")

	for _, member := range args[2:] {
		if held == nil {
			_, _ = out.WriteString("_\r\n")

			continue
		}

		score, ok := held.zset[member]
		if !ok {
			_, _ = out.WriteString("_\r\n")

			continue
		}

		_, _ = out.WriteString(bulk(strconv.FormatInt(score, 10)))
	}

	return out.String()
}

// scoreBound reads a ZRANGEBYSCORE bound: -inf, +inf, a whole score, or "(" and a whole score for an exclusive one.
func scoreBound(text string) (int64, bool, bool) {
	switch strings.ToLower(text) {
	case "-inf":
		return math.MinInt64, false, true
	case "+inf", "inf":
		return math.MaxInt64, false, true
	}

	value, err := strconv.ParseInt(strings.TrimPrefix(text, "("), 10, 64)

	return value, strings.HasPrefix(text, "("), err == nil
}

// scoreRange is the bounds of a ZRANGEBYSCORE.
type scoreRange struct {
	low, high         int64
	lowOpen, highOpen bool
}

// has reports that the score is inside the bounds.
func (r scoreRange) has(score int64) bool {
	return (score > r.low || (score == r.low && !r.lowOpen)) && (score < r.high || (score == r.high && !r.highOpen))
}

// limitOf reads the optional LIMIT offset count of a ZRANGEBYSCORE (everything when absent).
func limitOf(args []string) (int, int) {
	const limited = 8

	if len(args) != limited {
		return 0, math.MaxInt
	}

	offset, _ := strconv.Atoi(args[6])
	count, _ := strconv.Atoi(args[7])

	return offset, count
}

// zrangebyscore answers ZRANGEBYSCORE key min max WITHSCORES [LIMIT offset count]; equal scores sort by member bytes.
func (s *Store) zrangebyscore(args []string) string {
	const plain, limited = 5, 8

	if (len(args) != plain && len(args) != limited) || !strings.EqualFold(args[4], "WITHSCORES") ||
		(len(args) == limited && !strings.EqualFold(args[5], "LIMIT")) {
		return "-ERR the fake takes ZRANGEBYSCORE key min max WITHSCORES [LIMIT offset count]\r\n"
	}

	var bounds scoreRange

	var lowOK, highOK bool

	bounds.low, bounds.lowOpen, lowOK = scoreBound(args[2])
	bounds.high, bounds.highOpen, highOK = scoreBound(args[3])

	if !lowOK || !highOK {
		return "-ERR min or max is not a whole score\r\n"
	}

	offset, count := limitOf(args)

	held := s.data[args[1]]

	var members []string

	if held != nil {
		for member, score := range held.zset {
			if bounds.has(score) {
				members = append(members, member)
			}
		}
	}

	sortMembers(members, held)

	members = members[min(offset, len(members)):]
	members = members[:min(count, len(members))]

	return s.withScores(members, held)
}

// sortMembers orders members by score, then by member bytes: the order of a real sorted set.
func sortMembers(members []string, held *entry) {
	slices.SortFunc(members, func(a, b string) int {
		if c := held.zset[a] - held.zset[b]; c != 0 {
			return int(c)
		}

		return strings.Compare(a, b)
	})
}

// withScores is the reply of a range command: member and score pairs. It counts the members served.
func (s *Store) withScores(members []string, held *entry) string {
	var out strings.Builder

	s.served += len(members)

	_, _ = out.WriteString("*" + strconv.Itoa(pairSize*len(members)) + "\r\n")

	for _, member := range members {
		_, _ = out.WriteString(bulk(member) + bulk(strconv.FormatInt(held.zset[member], 10)))
	}

	return out.String()
}

// ordered is the members of the sorted set at the key in order (nil for no set).
func (s *Store) ordered(key string) ([]string, *entry) {
	held := s.data[key]
	if held == nil {
		return nil, nil
	}

	members := slices.Collect(maps.Keys(held.zset))
	sortMembers(members, held)

	return members, held
}

// zrange answers ZRANGE key start stop WITHSCORES by index; a negative index counts from the end.
func (s *Store) zrange(args []string) string {
	const withScores = 5

	if len(args) != withScores || !strings.EqualFold(args[4], "WITHSCORES") {
		return "-ERR the fake takes ZRANGE key start stop WITHSCORES\r\n"
	}

	first, firstErr := strconv.Atoi(args[2])
	last, lastErr := strconv.Atoi(args[3])

	if firstErr != nil || lastErr != nil {
		return "-ERR value is not an integer or out of range\r\n"
	}

	members, held := s.ordered(args[1])
	if first < 0 {
		first = max(len(members)+first, 0)
	}

	if last < 0 {
		last += len(members)
	}

	last = min(last, len(members)-1)
	if first > last {
		return "*0\r\n"
	}

	return s.withScores(members[first:last+1], held)
}

func (s *Store) zscore(args []string) string {
	if held := s.data[args[1]]; held != nil {
		if score, ok := held.zset[args[2]]; ok {
			return bulk(strconv.FormatInt(score, 10))
		}
	}

	return "_\r\n"
}

func (s *Store) zrank(args []string) string {
	members, _ := s.ordered(args[1])

	if at := slices.Index(members, args[2]); at >= 0 {
		return integer(at)
	}

	return "_\r\n"
}

// zcount answers ZCOUNT key min max with whole-score bounds.
func (s *Store) zcount(args []string) string {
	var bounds scoreRange

	var lowOK, highOK bool

	bounds.low, bounds.lowOpen, lowOK = scoreBound(args[2])
	bounds.high, bounds.highOpen, highOK = scoreBound(args[3])

	if !lowOK || !highOK {
		return "-ERR min or max is not a whole score\r\n"
	}

	count := 0

	if held := s.data[args[1]]; held != nil {
		for _, score := range held.zset {
			if bounds.has(score) {
				count++
			}
		}
	}

	return integer(count)
}

// maxWordBytes is the longest word of a command that the stub reads: a client that announces more is refused.
const maxWordBytes = 1 << 28

func readCommand(reader *bufio.Reader) ([]string, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return nil, fmt.Errorf("read: %w", err)
	}

	if !strings.HasPrefix(line, "*") {
		return nil, errProtocol
	}

	count, err := strconv.Atoi(strings.TrimSpace(line[1:]))
	if err != nil || count < 1 || count > math.MaxInt16 {
		return nil, errProtocol
	}

	args := make([]string, 0, count)

	for range count {
		arg, argErr := readBulk(reader)
		if argErr != nil {
			return nil, argErr
		}

		args = append(args, arg)
	}

	return args, nil
}

// readBulk reads one bulk string of a command.
func readBulk(reader *bufio.Reader) (string, error) {
	header, err := reader.ReadString('\n')
	if err != nil {
		return "", fmt.Errorf("read: %w", err)
	}

	if !strings.HasPrefix(header, "$") {
		return "", errProtocol
	}

	size, err := strconv.Atoi(strings.TrimSpace(header[1:]))
	if err != nil || size < 0 || size > maxWordBytes {
		return "", errProtocol
	}

	// read what the client sends, not what it says it will send: a length that lies allocates nothing
	buf, err := boundedio.Read(io.LimitReader(reader, int64(size)+crlfLen), int64(size)+crlfLen)
	if err != nil {
		return "", fmt.Errorf("read: %w", err)
	}

	if len(buf) != size+crlfLen {
		return "", fmt.Errorf("read: %w", io.ErrUnexpectedEOF)
	}

	return string(buf[:size]), nil
}

// faultReply is what a step answers: the text, whether the connection stays open, and whether the caller must hang
// (wait for the store to close) outside the lock.
type faultReply struct {
	text string
	send bool
	hang bool
}

// fault applies the fault that is due, if one is; the caller holds the lock. handled is false when the command goes
// on to the store.
func (s *Store) fault() (faultReply, bool) {
	if s.nextErr == FaultNone {
		return faultReply{}, false
	}

	if s.skip > 0 {
		s.skip--

		return faultReply{}, false
	}

	applied := s.nextErr
	s.nextErr = FaultNone

	switch applied {
	case FaultError:
		return faultReply{text: "-ERR boom\r\n", send: true}, true
	case FaultReply:
		return faultReply{text: "-" + s.reply + "\r\n", send: true}, true
	case FaultHang:
		return faultReply{hang: true}, true
	case FaultClose:
		return faultReply{}, true
	case FaultNone:
	}

	return faultReply{}, false
}

func (s *Store) execDenial(name string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	text, ok := s.execDenied[name]

	return text, ok
}

func (s *Store) denial(name string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	text, ok := s.denied[name]

	return text, ok
}
