package admintest

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"maps"
	"net"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
)

const (
	protoMax = 1 << 20
	crlfLen  = 2

	// The replies of the commit script that the stub gives.
	replyTempGone      = 2
	replyCountMismatch = 3
	replyAlready       = 5
	respOK             = "+OK\r\n"

	opSADD   = "SADD"
	opSREM   = "SREM"
	opSET    = "SET"
	opGET    = "GET"
	opUnlink = "UNLINK"
	opSCAN   = "SCAN"

	scriptLoadArgs = 3
)

// errWrongType is the reply of a server to a hash command on a key that holds a string.
const errWrongType = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"

// stubPage is how many members a page of SSCAN holds, so that a client has to follow the cursor.
const stubPage = 2

// versionOnlyArg is the place of the version-only flag among the arguments of the metadata script.
const versionOnlyArg = 7

// epochArg is the place of the epoch among the arguments of the metadata script.
const epochArg = 8

// formatArg..writerArg are the places of the format and writer hints among the arguments of the metadata script.
const (
	formatArg     = 9
	normalizeArg  = 10
	maxIDBytesArg = 11
	writerArg     = 12
)

// Stub is a loopback server that speaks the RESP of the commands that the write side sends, over a small
// keyspace. Its listener is open from the start. It lets the two client implementations run without a container.
type Stub struct {
	redirect     string // see [Stub.RedirectPages]
	ln           net.Listener
	ttl          map[string]string
	strs         map[string]string
	hashes       map[string]map[string]string
	scripts      map[string]string
	commands     map[string]int
	conns        map[net.Conn]struct{}
	writeCounts  map[string]int
	sets         map[string]map[string]bool
	gate         chan struct{}
	denyPrefix   string
	denyCommand  string
	peers        []*Stub
	slotViews    []string
	epochs       []string
	noNodes      bool
	virtualNodes bool
	accepting    sync.WaitGroup
	wg           sync.WaitGroup
	refuseAt     int
	denied       int
	dropAt       int
	refuseNth    int
	unlinks      int
	evals        int
	handOvers    int
	mu           sync.Mutex
	dropped      bool
	noUnlink     bool
	refuseUnlink bool
	scanFails    bool
	emptyRole    bool
	wrongRole    bool
	reversed     bool
	pagedScan    bool
}

// StartStub starts a stub server on a loopback port, closed when the test ends. With noUnlink it answers UNLINK as an
// unknown command, as an old server does.
func StartStub(t *testing.T, noUnlink bool) *Stub {
	t.Helper()

	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	srv := &Stub{
		ln:          lis,
		sets:        map[string]map[string]bool{},
		strs:        map[string]string{},
		hashes:      map[string]map[string]string{},
		scripts:     map[string]string{},
		commands:    map[string]int{},
		ttl:         map[string]string{},
		conns:       map[net.Conn]struct{}{},
		noUnlink:    noUnlink,
		writeCounts: map[string]int{},
	}

	srv.accepting.Add(1)

	go srv.accept()

	t.Cleanup(func() {
		//nolint:errcheck // test stub parses/writes controlled protocol fixture
		_ = lis.Close()

		srv.accepting.Wait() // no connection is accepted (and tracked) after this

		srv.mu.Lock()
		for conn := range srv.conns {
			//nolint:errcheck // test stub parses/writes controlled protocol fixture
			_ = conn.Close()
		}
		srv.mu.Unlock()

		srv.wg.Wait()
	})

	return srv
}

// RefuseUnlink makes the server answer UNLINK with an error of its own (it is out of memory), not the one of a server
// that has no such command.
func (s *Stub) RefuseUnlink() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.refuseUnlink = true
}

// RefuseUnlinkAt makes the server answer the nth UNLINK with an error of its own and run the others.
func (s *Stub) RefuseUnlinkAt(nth int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.refuseNth = nth
}

// Seed puts members in a set of the server, as the data of a test, and sets the expiry of the key when ttl is above
// zero. It returns how many members were new.
func (s *Stub) Seed(_ context.Context, key string, members []string, ttl time.Duration) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	added := s.sadd(append([]string{"SADD", key}, members...), false)
	if ttl > 0 {
		s.ttl[key] = strconv.FormatInt(ttl.Milliseconds(), 10)
	}

	count, err := strconv.ParseInt(strings.TrimPrefix(strings.TrimSpace(added), ":"), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("stub: %w", err)
	}

	return count, nil
}

// Unseed takes members out of a set of the server, as the data of a test, and returns how many were there.
func (s *Stub) Unseed(_ context.Context, key string, members []string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	removed := s.srem(append([]string{"SREM", key}, members...))

	count, err := strconv.ParseInt(strings.TrimPrefix(strings.TrimSpace(removed), ":"), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("stub: %w", err)
	}

	return count, nil
}

// Subject is a store of the stub as a subject of the shared cases: the data of a case goes into the stub.
func (s *Stub) Subject(store segmentadmin.Store) *Subject { return NewSubject(store, s.Seed, s.Unseed) }

// Addr is the address that a client connects to.
func (s *Stub) Addr() string { return s.ln.Addr().String() }

// RefuseEval makes the server answer the nth EVAL with an error, without running it.
func (s *Stub) RefuseEval(nth int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.refuseAt = nth
}

// DenyScript makes the server answer a script that starts with prefix ("-- meta") as a server does to a user whose ACL
// lacks a command that the script calls: NOPERM, naming command. Nothing is run. Denied counts the refusals.
func (s *Stub) DenyScript(prefix, command string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.denyPrefix, s.denyCommand = prefix, command
}

// Denied is how many scripts [Stub.DenyScript] refused.
func (s *Stub) Denied() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.denied
}

// DropReplyOfEval makes the server apply the nth EVAL and then close the connection without answering.
func (s *Stub) DropReplyOfEval(nth int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.dropAt = nth
}

// SeedHash puts a hash in the keyspace, as a writer of another version or a person could.
func (s *Stub) SeedHash(key string, fields map[string]string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.hashes[key] = maps.Clone(fields)
}

// Commands is how many commands of a name the server has run (UNLINK, EVALSHA ...): a pipeline of many commands
// counts them all, so a test can tell one command for many keys from one command for each key.
func (s *Stub) Commands(name string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.commands[name]
}

// Writes is how many times SET wrote a key.
func (s *Stub) Writes(key string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.writeCounts[key]
}

func (s *Stub) accept() {
	defer s.accepting.Done()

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

func readCommand(reader *bufio.Reader) ([]string, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		return nil, fmt.Errorf("read command: %w", err)
	}

	count, err := strconv.Atoi(strings.TrimSpace(line[1:]))
	if err != nil || count < 0 || count > protoMax {
		return nil, io.ErrUnexpectedEOF
	}

	args := make([]string, 0, count)

	for range count {
		head, headErr := reader.ReadString('\n')
		if headErr != nil {
			return nil, fmt.Errorf("read size: %w", headErr)
		}

		size, sizeErr := strconv.Atoi(strings.TrimSpace(head[1:]))
		if sizeErr != nil || size < 0 || size > protoMax {
			return nil, io.ErrUnexpectedEOF
		}

		buf := make([]byte, size+crlfLen)

		_, readErr := io.ReadFull(reader, buf)
		if readErr != nil {
			return nil, fmt.Errorf("read argument: %w", readErr)
		}

		args = append(args, string(buf[:size]))
	}

	return args, nil
}

func (s *Stub) serve(conn net.Conn) {
	//nolint:errcheck // test stub parses/writes controlled protocol fixture
	defer func() { _ = conn.Close() }() // Stop may have closed it first, a stub has no one to tell

	reader, writer := bufio.NewReader(conn), bufio.NewWriter(conn)

	queued := make([]string, 0, 1) // the replies of the commands of a transaction

	open := false

	for {
		args, err := readCommand(reader)
		if err != nil || len(args) == 0 {
			return
		}

		name := strings.ToUpper(args[0])

		var reply string

		switch {
		case name == "MULTI":
			open, queued, reply = true, nil, respOK
		case name == "EXEC":
			reply = "*" + strconv.Itoa(len(queued)) + "\r\n" + strings.Join(queued, "")
			open = false
		case open:
			queued = append(queued, s.run(name, args))
			reply = "+QUEUED\r\n"
		default:
			s.waitAtGate(name)

			reply = s.run(name, args)
		}

		if s.takeDrop() {
			return // the command was applied and the reply is lost: the connection ends
		}

		//nolint:errcheck // test stub parses/writes controlled protocol fixture
		_, _ = writer.WriteString(reply)

		if reader.Buffered() == 0 && writer.Flush() != nil {
			return
		}
	}
}

// takeDrop tells whether the reply of the command that just ran must be dropped.
func (s *Stub) takeDrop() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	drop := s.dropped
	s.dropped = false

	return drop
}

func integer(n int) string { return ":" + strconv.Itoa(n) + "\r\n" }

func bulk(val string) string { return "$" + strconv.Itoa(len(val)) + "\r\n" + val + "\r\n" }

func (s *Stub) run(name string, args []string) string {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.commands[name]++

	switch name {
	case "HELLO":
		return "%1\r\n+server\r\n+valkey\r\n"
	case "CLIENT", "SELECT":
		return respOK
	case "CLUSTER":
		return s.cluster(args)
	case "ROLE":
		if s.emptyRole {
			return "*0\r\n"
		}

		if s.wrongRole {
			return "*1\r\n:1\r\n" // the first element is a number, not the name of a role
		}

		if len(s.peers) > 0 {
			return "*1\r\n" + bulk("master")
		}
	case opSCAN, cmdSScan:
		if reply := s.scanFault(name, args); reply != "" {
			return reply
		}
	case "PING":
		return "+PONG\r\n"
	}

	return s.runData(name, args)
}

// scanFault is the error that a test scripted for a page of SCAN or SSCAN, "" for none. The caller holds the lock.
func (s *Stub) scanFault(name string, args []string) string {
	switch {
	case name == opSCAN && s.scanFails:
		return "-ERR the scan of this node failed\r\n"
	case name == cmdSScan && s.redirect != "" && args[2] != "0":
		return "-" + s.redirect + "\r\n"
	}

	return ""
}

// runData runs the commands on the keyspace. The caller holds the lock.
func (s *Stub) runData(name string, args []string) string {
	switch name {
	case opSADD:
		return s.sadd(args, false)
	case opSREM:
		return s.srem(args)
	case opSET:
		return s.set(args)
	case "RENAME":
		return s.rename(args[1], args[2])
	case "HSET":
		return s.hset(args)
	case opGET, "PEXPIRE", "PERSIST":
		return s.runKey(name, args)
	case "SCRIPT", "EVALSHA":
		return s.runScript(name, args)
	case "EVAL":
		return s.eval(args)
	case "SCARD":
		return integer(len(s.sets[args[1]]))
	case "PTTL":
		return s.pttl(args[1])
	case "SCAN":
		s.handOverAt(args[1])

		return s.scan(args)
	case cmdSScan, "SMISMEMBER", "EXISTS", "HGETALL", "HMGET":
		return s.runRead(name, args)
	}

	return s.runDelete(name, args)
}

func (s *Stub) runKey(name string, args []string) string {
	switch name {
	case opGET:
		if val, ok := s.strs[args[1]]; ok {
			return bulk(val)
		}

		return "$-1\r\n"
	case "PEXPIRE":
		if s.exists(args[1]) {
			s.ttl[args[1]] = args[2]

			return integer(1)
		}

		return integer(0)
	}

	delete(s.ttl, args[1])

	return integer(1)
}

func (s *Stub) runDelete(name string, args []string) string {
	if name == opUnlink {
		s.unlinks++
	}

	switch {
	case name == opUnlink && s.refuseNth > 0 && s.unlinks == s.refuseNth:
		return "-OOM command not allowed when used memory > 'maxmemory'\r\n"
	case name == opUnlink && s.refuseUnlink:
		return "-OOM command not allowed when used memory > 'maxmemory'\r\n"
	case name == opUnlink && s.noUnlink:
		return unknownCommand("UNLINK", args[1:])
	case name == opUnlink, name == "DEL":
		removed := 0

		for _, key := range args[1:] {
			if s.exists(key) {
				removed++
			}

			s.del(key)
		}

		return integer(removed)
	}

	return "-ERR unknown command '" + name + "'\r\n"
}

// unknownCommand is the text of Redis and Valkey for a command that they do not know: the name, then every argument
// in quotes, each followed by one space.
func unknownCommand(name string, args []string) string {
	var list strings.Builder

	for _, arg := range args {
		_, _ = list.WriteString("'" + arg + "' ")
	}

	return "-ERR unknown command '" + name + "', with args beginning with: " + list.String() + "\r\n"
}

// isString tells whether the key holds a string.
func (s *Stub) isString(key string) bool {
	_, str := s.strs[key]

	return str
}

func (s *Stub) exists(key string) bool {
	_, set := s.sets[key]
	_, str := s.strs[key]
	_, hash := s.hashes[key]

	return set || str || hash
}

// runRead runs the commands that read a set, keys or a hash.
func (s *Stub) runRead(name string, args []string) string {
	switch name {
	case cmdSScan:
		s.handOverAt(args[2])

		return s.sscan(args[1], args[2])
	case "SMISMEMBER":
		return s.smismember(args[1], args[2:])
	case "EXISTS":
		return s.existsCount(args[1:])
	case "HMGET":
		return s.hmget(args[1], args[2:])
	}

	return s.hgetall(args[1])
}

// hmget answers the requested fields of a hash, with nil bulk strings for missing fields.
func (s *Stub) hmget(key string, fields []string) string {
	hash := s.hashes[key]

	var out strings.Builder

	_, _ = out.WriteString("*" + strconv.Itoa(len(fields)) + "\r\n")

	for _, field := range fields {
		if val, ok := hash[field]; ok {
			_, _ = out.WriteString(bulk(val))
		} else {
			_, _ = out.WriteString("$-1\r\n")
		}
	}

	return out.String()
}

// smismember answers, for each member, whether it is in the set.
func (s *Stub) smismember(key string, members []string) string {
	var out strings.Builder

	_, _ = out.WriteString("*" + strconv.Itoa(len(members)) + "\r\n")

	for _, member := range members {
		_, _ = out.WriteString(integer(btoi(s.sets[key][member])))
	}

	return out.String()
}

// existsCount answers how many of the keys exist.
func (s *Stub) existsCount(keys []string) string {
	count := 0

	for _, key := range keys {
		count += btoi(s.exists(key))
	}

	return integer(count)
}

func btoi(on bool) int {
	if on {
		return 1
	}

	return 0
}

// sscan answers the members a page at a time, in order; the cursor is the index of the next member.
func (s *Stub) sscan(key, cursor string) string {
	members := slices.Sorted(maps.Keys(s.sets[key]))
	if s.reversed {
		slices.Reverse(members)
	}

	//nolint:errcheck // test stub parses/writes controlled protocol fixture
	from, _ := strconv.Atoi(cursor)
	from = min(from, len(members))
	end := min(from+stubPage, len(members))
	next := end

	if end == len(members) {
		next = 0
	}

	var out strings.Builder

	_, _ = out.WriteString("*2\r\n" + bulk(strconv.Itoa(next)) + "*" + strconv.Itoa(end-from) + "\r\n")

	for _, member := range members[from:end] {
		_, _ = out.WriteString(bulk(member))
	}

	return out.String()
}

// hgetall answers a hash as a RESP3 map.
func (s *Stub) hgetall(key string) string {
	if s.isString(key) {
		return errWrongType
	}

	names := slices.Sorted(maps.Keys(s.hashes[key]))

	var out strings.Builder

	_, _ = out.WriteString("%" + strconv.Itoa(len(names)) + "\r\n")

	for _, name := range names {
		_, _ = out.WriteString(bulk(name) + bulk(s.hashes[key][name]))
	}

	return out.String()
}

func (s *Stub) sadd(args []string, remove bool) string {
	if remove {
		return s.srem(args)
	}

	set := s.sets[args[1]]
	if set == nil {
		set = map[string]bool{}
		s.sets[args[1]] = set
	}

	added := 0

	for _, member := range args[2:] {
		if !set[member] {
			set[member] = true
			added++
		}
	}

	return integer(added)
}

func (s *Stub) srem(args []string) string {
	removed := 0

	for _, member := range args[2:] {
		if s.sets[args[1]][member] {
			delete(s.sets[args[1]], member)

			removed++
		}
	}

	return integer(removed)
}

func (s *Stub) set(args []string) string {
	s.writeCounts[args[1]]++

	if slices.ContainsFunc(args[3:], func(arg string) bool { return strings.EqualFold(arg, "NX") }) &&
		s.exists(args[1]) {
		return "$-1\r\n"
	}

	s.strs[args[1]] = args[2]

	return respOK
}

func (s *Stub) rename(from, dest string) string {
	if set, ok := s.sets[from]; ok {
		delete(s.sets, from)
		s.sets[dest] = set
		s.ttl[dest] = s.ttl[from]
		delete(s.ttl, from)

		return respOK
	}

	return "-ERR no such key\r\n"
}

func (s *Stub) del(key string) {
	delete(s.sets, key)
	delete(s.strs, key)
	delete(s.hashes, key)
	delete(s.ttl, key)
}

func (s *Stub) pttl(key string) string {
	switch {
	case !s.exists(key):
		return integer(-2)
	case s.ttl[key] == "":
		return integer(-1)
	}

	//nolint:errcheck // test stub parses/writes controlled protocol fixture
	millis, _ := strconv.Atoi(s.ttl[key])

	return integer(millis)
}

// scan answers every matching key in one page, or in pages of stubPage after [Stub.HandOverScans]: the pattern is a
// prefix, then *.
func (s *Stub) scan(args []string) string {
	pattern := "*"

	for i := 2; i+1 < len(args); i++ {
		if strings.EqualFold(args[i], "MATCH") {
			pattern = args[i+1]
		}
	}

	seen := map[string]bool{}

	for _, group := range []func(func(string)){
		func(add func(string)) {
			for key := range s.strs {
				add(key)
			}
		},
		func(add func(string)) {
			for key := range s.sets {
				add(key)
			}
		},
		func(add func(string)) {
			for key := range s.hashes {
				add(key)
			}
		},
	} {
		group(func(key string) {
			//nolint:errcheck // test stub parses/writes controlled protocol fixture
			if ok, _ := path.Match(pattern, key); ok { // the same wildcards and escapes as a server's MATCH
				seen[key] = true
			}
		})
	}

	keys, next := s.scanPageOf(slices.Sorted(maps.Keys(seen)), args[1]) // a scan covers keys of every type

	out := "*2\r\n" + bulk(next) + "*" + strconv.Itoa(len(keys)) + "\r\n"

	var outSb331 strings.Builder
	for _, key := range keys {
		_, _ = outSb331.WriteString(bulk(key))
	}

	out += outSb331.String()

	return out
}

// eval runs, natively, the scripts of the write side: they are told apart by what they call.
func (s *Stub) eval(args []string) string {
	if s.refuseAt > 0 && s.evals+1 == s.refuseAt {
		s.evals++

		return "-ERR refused\r\n"
	}

	if s.denyPrefix != "" && strings.HasPrefix(args[1], s.denyPrefix) {
		s.denied++

		return "-NOPERM this user has no permissions to run the '" + s.denyCommand + "' command\r\n"
	}

	//nolint:errcheck // test stub parses/writes controlled protocol fixture
	count, _ := strconv.Atoi(args[2])
	keys, argv := args[3:3+count], args[3+count:]

	var reply string

	switch {
	case strings.HasPrefix(args[1], "-- lock"):
		reply = s.evalLock(keys, argv)
	case strings.HasPrefix(args[1], "-- renew"):
		reply = s.evalRenew(keys, argv)
	case strings.HasPrefix(args[1], "-- claim"):
		reply = s.evalClaim(keys, argv)
	case strings.HasPrefix(args[1], "-- apply"):
		reply = s.evalApply(keys, argv)
	case strings.HasPrefix(args[1], "-- set pending"), strings.HasPrefix(args[1], "-- clear pending"),
		strings.HasPrefix(args[1], "-- meta"), strings.HasPrefix(args[1], "-- announce"):
		reply = s.evalRecord(args[1], keys, argv)
	case strings.Contains(args[1], "UNLINK"):
		reply = s.evalCommit(keys, argv)
	case strings.Contains(args[1], "SADD"):
		reply = s.evalStage(keys, argv)
	default:
		reply = s.evalUnlock(keys, argv)
	}

	s.evals++
	s.dropped = s.dropAt == s.evals

	return reply
}

func (s *Stub) evalLock(keys, argv []string) string {
	holder, held := s.strs[keys[0]]

	switch {
	case !held:
		s.strs[keys[0]] = argv[0]
		s.ttl[keys[0]] = argv[1]

		return integer(1)
	case holder == argv[0]:
		s.ttl[keys[0]] = argv[1]

		return integer(1)
	}

	return integer(0)
}

// evalRenew is the renew script: the ttl moves only while the key holds the token.
func (s *Stub) evalRenew(keys, argv []string) string {
	if s.strs[keys[0]] != argv[0] {
		return integer(0)
	}

	s.extend(keys[0], argv[1])

	return integer(1)
}

// extend is the extend function of the scripts: the life of the key moves only when the new one is longer.
func (s *Stub) extend(key, ttlMS string) {
	left, set := strconv.Atoi(s.ttl[key])
	//nolint:errcheck // test stub parses/writes controlled protocol fixture
	want, _ := strconv.Atoi(ttlMS)

	if set != nil || left < want { // a key without an expiry gets one
		s.ttl[key] = ttlMS
	}
}

func (s *Stub) evalApply(keys, argv []string) string {
	if s.strs[keys[0]] != argv[0] {
		return integer(-1)
	}

	verb := opSADD
	if argv[2] == "rem" {
		verb = opSREM
	}

	s.extend(keys[0], argv[1])

	return s.sadd(append([]string{verb, keys[1]}, argv[3:]...), verb == opSREM)
}

// runScript answers SCRIPT LOAD and EVALSHA: a script that was loaded runs as EVAL does.
func (s *Stub) runScript(name string, args []string) string {
	if name == "SCRIPT" {
		return s.scriptLoad(args)
	}

	script, ok := s.scripts[args[1]]
	if !ok {
		return "-NOSCRIPT No matching script. Please use EVAL.\r\n"
	}

	return s.eval(append([]string{"EVAL", script}, args[2:]...))
}

// scriptLoad answers SCRIPT LOAD with an id that EVALSHA takes.
func (s *Stub) scriptLoad(args []string) string {
	if len(args) != scriptLoadArgs || !strings.EqualFold(args[1], "LOAD") {
		return "-ERR unknown subcommand\r\n"
	}

	sha := "stub-script-" + strconv.Itoa(len(s.scripts)) // a client that asks for the id takes it from the reply
	s.scripts[sha] = args[2]

	return bulk(sha)
}

// setIfAbsent is the set of a field that is missing and not empty.
func setIfAbsent(hash map[string]string, field, value string) {
	if _, has := hash[field]; !has && value != "" {
		hash[field] = value
	}
}

// setLayoutAndMode sets the layout and mode of a record; a writer that lost its lock sets them only where they are
// missing (HGET, then HSET), so that the record always decodes.
func setLayoutAndMode(hash map[string]string, layout, mode string, onlyIfMissing bool) {
	for field, value := range map[string]string{"layout": layout, "mode": mode} {
		if _, has := hash[field]; !onlyIfMissing || !has {
			hash[field] = value
		}
	}
}

// refused tells whether a guarded script finds that the lock key does not hold the token: an empty token is no check.
func (s *Stub) refused(key, token string) bool { return token != "" && s.strs[key] != token }

func (s *Stub) evalMeta(keys, argv []string) string {
	if s.refused(keys[0], argv[0]) {
		return integer(-1)
	}

	meta, rest := keys[1], keys[2:]

	if s.isString(meta) {
		return errWrongType
	}

	hash := s.hashes[meta]
	if fmtVal, hasFmt := hash["format"]; hasFmt && fmtVal != "1" {
		return integer(segmentadmin.MetaUnsupportedFormat)
	}

	if hash == nil {
		hash = map[string]string{}
		s.hashes[meta] = hash
	}

	version := int(nextVersion(hash["version"])) // a damaged version counts as zero, as in the script
	hash["version"] = strconv.Itoa(version)
	hash["updatedAt"] = argv[1]

	if len(argv) > epochArg {
		setIfAbsent(hash, "epoch", argv[epochArg])
	}

	versionOnly := len(argv) > versionOnlyArg && argv[versionOnlyArg] == "1" // the writer cannot prove its lock

	setLayoutAndMode(hash, argv[2], argv[3], versionOnly)
	s.applyStubMetaFields(hash, rest, argv, versionOnly)

	return integer(version)
}

func (s *Stub) applyStubMetaFields(hash map[string]string, rest, argv []string, versionOnly bool) {
	if !versionOnly {
		setStubHint(hash, "format", argv, formatArg)
		setStubHint(hash, "normalize", argv, normalizeArg)
		setStubHint(hash, "maxIdBytes", argv, maxIDBytesArg)
		setStubHint(hash, "writer", argv, writerArg)
	}

	switch {
	case versionOnly:
	case len(rest) > 0:
		hash["members"] = strconv.Itoa(len(s.sets[rest[0]]))
	case argv[5] == "1":
		hash["members"] = argv[4]
	default:
		delete(hash, "members")
	}

	if len(argv) > 6 && argv[6] != "" && hash["pending"] == argv[6] {
		delete(hash, "pending")
	}
}

func setStubHint(hash map[string]string, field string, argv []string, idx int) {
	if len(argv) > idx && argv[idx] != "" {
		hash[field] = argv[idx]
	}
}

// evalRecord runs the scripts of the metadata record and of the pending mark, told apart by their first line.
func (s *Stub) evalRecord(script string, keys, argv []string) string {
	switch {
	case strings.HasPrefix(script, "-- set pending"):
		return s.evalSetPending(keys, argv)
	case strings.HasPrefix(script, "-- clear pending"):
		return s.evalClearPending(keys, argv)
	case strings.HasPrefix(script, "-- announce"):
		if s.refused(keys[0], argv[0]) {
			return integer(-1)
		}

		s.strs[keys[1]] = argv[1]

		return integer(1)
	}

	return s.evalMeta(keys, argv)
}

// hset sets one field of a hash: HSET key field value.
func (s *Stub) hset(args []string) string {
	if s.hashes[args[1]] == nil {
		s.hashes[args[1]] = map[string]string{}
	}

	var added int

	for i := 2; i+1 < len(args); i += 2 {
		_, had := s.hashes[args[1]][args[i]]
		s.hashes[args[1]][args[i]] = args[i+1]

		if !had {
			added++
		}
	}

	return integer(added)
}

// evalSetPending sets the pending field of a hash and answers {1, the id that it replaced}, or {0, ""} when the lock
// does not hold the token.
func (s *Stub) evalSetPending(keys, argv []string) string {
	if s.refused(keys[0], argv[0]) {
		return "*2\r\n" + integer(0) + bulk("")
	}

	if s.isString(keys[1]) {
		return errWrongType
	}

	if fmtVal, hasFmt := s.hashes[keys[1]]["format"]; hasFmt && fmtVal != "1" {
		return "*2\r\n" + integer(segmentadmin.MetaUnsupportedFormat) + bulk("")
	}

	if s.hashes[keys[1]] == nil {
		s.hashes[keys[1]] = map[string]string{}
	}

	previous := s.hashes[keys[1]]["pending"]
	s.hashes[keys[1]]["pending"] = argv[1]

	return "*2\r\n" + integer(1) + bulk(previous)
}

// evalClearPending removes the pending field of a hash when it holds the id, and the lock the token.
func (s *Stub) evalClearPending(keys, argv []string) string {
	if s.refused(keys[0], argv[0]) {
		return integer(-1)
	}

	if s.hashes[keys[1]]["pending"] != argv[1] {
		return integer(0)
	}

	delete(s.hashes[keys[1]], "pending")

	return integer(1)
}

func (s *Stub) evalClaim(keys, argv []string) string {
	if s.strs[keys[0]] != argv[0] {
		return integer(0)
	}

	if argv[2] == "1" {
		s.del(keys[2])
	}

	s.strs[keys[1]] = argv[1]

	return integer(1)
}

func (s *Stub) evalUnlock(keys, argv []string) string {
	removed := 0

	if s.strs[keys[0]] == argv[0] {
		s.del(keys[0])
		s.del(keys[1])

		removed = 2
	}

	if s.strs[keys[2]] == argv[0] {
		s.del(keys[2])

		removed++
	}

	return integer(removed)
}

func (s *Stub) evalStage(keys, argv []string) string {
	switch {
	case s.strs[keys[0]] != argv[0]:
		return integer(-1)
	case argv[2] != "1" && !s.exists(keys[1]):
		return integer(-2)
	}

	reply := s.sadd(append([]string{"SADD", keys[1]}, argv[4:]...), false)
	s.ttl[keys[1]] = argv[1]
	s.extend(keys[0], argv[3])

	return reply
}

func (s *Stub) evalCommit(keys, argv []string) string {
	//nolint:errcheck // test stub parses/writes controlled protocol fixture
	want, _ := strconv.Atoi(argv[1])

	switch {
	case s.strs[keys[4]] == argv[0]:
		return integer(replyAlready)
	case s.strs[keys[0]] != argv[0]:
		return integer(1)
	case argv[3] == "1":
		s.del(keys[2])
		s.record(keys, argv)

		return integer(0)
	case !s.exists(keys[1]):
		return integer(replyTempGone)
	case len(s.sets[keys[1]]) < want:
		return integer(replyCountMismatch)
	}

	if s.exists(keys[2]) {
		s.rename(keys[2], keys[3])
		s.ttl[keys[3]] = argv[2]
	}

	s.rename(keys[1], keys[2])
	delete(s.ttl, keys[2])

	s.record(keys, argv)

	return integer(0)
}

func (s *Stub) record(keys, argv []string) {
	s.strs[keys[4]] = argv[0]

	if argv[4] == "" {
		s.del(keys[5])
	} else {
		s.strs[keys[5]] = argv[4]
	}
}
