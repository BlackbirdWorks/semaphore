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

// ScanPage is how many elements a scan returns before it hands out a cursor: small, so that tests walk several pages.
const ScanPage = 3

// maxWordBytes is the longest word of a command that the stub reads: a client that announces more is refused.
const maxWordBytes = 1 << 28

var errProtocol = errors.New("not a command")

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

// Entry is what a key holds: a hash, a sorted set (member to score) or a string, and its expiry (Unix seconds, zero for
// none).
type Entry struct {
	Hash     map[string]int64
	ZSet     map[string]int64
	Text     string
	ExpireAt int64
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

// SetRole makes the store answer ROLE as a "master" (the default) or as a "slave" (a replica). ROLE is not logged and
// takes no injected fault: it is a question about the server, not a command of a test.
func (s *Store) SetRole(role string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.role = role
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

func (s *Store) stop() {
	close(s.done)

	//nolint:errcheck // in-memory valkey fake validates args upstream
	_ = s.listener.Close()

	s.mu.Lock()
	for conn := range s.conns {
		//nolint:errcheck // in-memory valkey fake validates args upstream
		_ = conn.Close()
	}
	s.mu.Unlock()

	s.wg.Wait()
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
	//nolint:errcheck // in-memory valkey fake validates args upstream
	defer func() { _ = conn.Close() }() // Stop may have closed it first, a stub has no one to tell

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
