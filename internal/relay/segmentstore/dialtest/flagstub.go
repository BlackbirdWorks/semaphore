package dialtest

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// defaultScanCount is the number of keys one SCAN returns when the command has no COUNT.
const defaultScanCount = 10

// cmdGetRange is the command that reads a part of a value.
const cmdGetRange = "GETRANGE"

// The arguments of a command that the stub reads by position.
const (
	argsOfGet     = 2 // GET key
	argsOfRange   = 4 // GETRANGE key start end
	scanArgsFirst = 2 // SCAN cursor [MATCH pattern] [COUNT n]
	helloAuthAt   = 2 // HELLO 3 AUTH user password
	helloAuthLen  = 5
	halves        = 2 // a value is answered in two halves
)

// readChunk is the size of one read of the watcher.
const readChunk = 4096

// extras is what the tests of a flag source arrange on a [Stub]: the string keyspace, per-key and per-command faults,
// credentials, and the log of the commands it received. Its zero value does nothing.
type extras struct {
	faultKey map[string]string
	faultCmd map[string]string
	// faultLeft is the number of commands that a fault of faultCmd still answers; a name that is not in it answers
	// until it is cleared.
	faultLeft map[string]int
	// faultExec are the replies that a command inside a transaction gets at EXEC (the command was queued).
	faultExec map[string]string
	held      map[string]func(context.Context)
	before    map[string]func()
	stalled   map[string]func(context.Context)
	topology  *topology
	user      string
	password  string
	log       [][]string
	mu        sync.Mutex
	needAuth  bool
}

// session is the state of one connection.
type session struct {
	// held is the connection that the commands are read through: it keeps what the watcher of a hold read.
	held   *stashConn
	queue  [][]string
	authed bool
	inTx   bool
	// aborted is a transaction with a command that was refused: EXEC discards it.
	aborted bool
}

// stalledRead is what a stalled read answers: the value, and whether the key is there.
type stalledRead struct {
	value string
	found bool
}

// stashConn is a connection that hands back first what [stashConn.watch] read while a hold was waiting.
type stashConn struct {
	net.Conn

	// pipelined gets the size of each read of the watcher.
	pipelined chan<- int
	stash     []byte
	mu        sync.Mutex
}

// intake is what the stub decides about a command while it holds the lock of the arrangements: the faults that apply,
// whether a login is due, and the hold or stall of the key.
type intake struct {
	before   func()
	hold     func(context.Context)
	stall    func(context.Context)
	fault    string
	needAuth bool
}

// scanRequest is a SCAN: where it starts, which keys it wants and how many it looks at.
type scanRequest struct {
	pattern string
	cursor  int
	count   int
}

// Put sets the string value of a key, as SET does.
func (s *Stub) Put(key, value string) {
	if s.extra.topology != nil {
		s = s.extra.topology.owner(key)
	}

	s.mu.Lock()
	s.values[key] = value
	s.mu.Unlock()
}

// PutSet makes the key a set, which a GET answers with WRONGTYPE.
func (s *Stub) PutSet(key string, members ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.sets[key] = map[string]bool{}

	for _, member := range members {
		s.sets[key][member] = true
	}
}

// PutHash makes the key a hash with the fields, as HSET does: HMGET answers from it.
func (s *Stub) PutHash(key string, fields map[string]string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.hashes == nil {
		s.hashes = map[string]map[string]string{}
	}

	s.hashes[key] = maps.Clone(fields)
}

// Delete removes a key, as DEL does.
func (s *Stub) Delete(key string) {
	s.mu.Lock()
	delete(s.values, key)
	delete(s.sets, key)
	delete(s.hashes, key)
	s.mu.Unlock()
}

// FailKey makes every GET of the key answer with raw (RESP bytes, for example "-NOPERM no permission\r\n") until it is
// called again for the key with an empty reply.
func (s *Stub) FailKey(key, raw string) {
	s.extra.mu.Lock()
	defer s.extra.mu.Unlock()

	if s.extra.faultKey == nil {
		s.extra.faultKey = map[string]string{}
	}

	if raw == "" {
		delete(s.extra.faultKey, key)

		return
	}

	s.extra.faultKey[key] = raw
}

// FailCommand makes every command of that name (SCAN, GET) answer with raw until it is called again with an empty
// reply.
func (s *Stub) FailCommand(name, raw string) {
	s.extra.mu.Lock()
	defer s.extra.mu.Unlock()

	if s.extra.faultCmd == nil {
		s.extra.faultCmd = map[string]string{}
	}

	if raw == "" {
		delete(s.extra.faultCmd, strings.ToUpper(name))
		delete(s.extra.faultLeft, strings.ToUpper(name))

		return
	}

	s.extra.faultCmd[strings.ToUpper(name)] = raw
}

// FailInExec makes every command of that name, once queued by MULTI, answer with raw inside the array that EXEC
// returns, as a server does when the ACL of the user changes between the queueing and EXEC; until it is called again
// with an empty reply. The command is accepted when queued.
func (s *Stub) FailInExec(name, raw string) {
	s.extra.mu.Lock()
	defer s.extra.mu.Unlock()

	if s.extra.faultExec == nil {
		s.extra.faultExec = map[string]string{}
	}

	if raw == "" {
		delete(s.extra.faultExec, strings.ToUpper(name))

		return
	}

	s.extra.faultExec[strings.ToUpper(name)] = raw
}

// execFault is the reply that a queued command gets at EXEC instead of its own, or the empty string.
func (s *Stub) execFault(name string) string {
	s.extra.mu.Lock()
	defer s.extra.mu.Unlock()

	return s.extra.faultExec[name]
}

// FailCommandTimes makes the next times commands of that name answer with raw, then goes back to the normal answers.
func (s *Stub) FailCommandTimes(name, raw string, times int) {
	s.FailCommand(name, raw)

	s.extra.mu.Lock()
	defer s.extra.mu.Unlock()

	if s.extra.faultLeft == nil {
		s.extra.faultLeft = map[string]int{}
	}

	s.extra.faultLeft[strings.ToUpper(name)] = times
}

// spend counts one answer of the fault of a command name against its limit, and drops the fault when none is left.
// The caller holds the lock.
func (s *Stub) spend(name string) {
	left, limited := s.extra.faultLeft[name]
	if !limited {
		return
	}

	if left <= 1 {
		delete(s.extra.faultLeft, name)
		delete(s.extra.faultCmd, name)

		return
	}

	s.extra.faultLeft[name] = left - 1
}

// Before makes the stub call hook just before it answers a command of that name (a writer that lands between two
// commands of a client). It runs outside the locks of the stub, so it may write to it. A nil hook clears it.
func (s *Stub) Before(name string, hook func()) {
	s.extra.mu.Lock()
	defer s.extra.mu.Unlock()

	if s.extra.before == nil {
		s.extra.before = map[string]func(){}
	}

	if hook == nil {
		delete(s.extra.before, strings.ToUpper(name))

		return
	}

	s.extra.before[strings.ToUpper(name)] = hook
}

// HoldKey makes a GET of the key call hold before it is answered, with a context that ends when the client closes the
// connection (a cancelled or timed out read); the answer follows when hold returns. A nil hold clears it.
func (s *Stub) HoldKey(key string, hold func(ctx context.Context)) {
	s.extra.mu.Lock()
	defer s.extra.mu.Unlock()

	if s.extra.held == nil {
		s.extra.held = map[string]func(context.Context){}
	}

	if hold == nil {
		delete(s.extra.held, key)

		return
	}

	s.extra.held[key] = hold
}

// StallKey makes a GET of the key answer in two parts: the size of the value and the first half of it, then a call of
// stall, with a context that ends when the client closes the connection, then the rest. A nil stall clears it.
func (s *Stub) StallKey(key string, stall func(ctx context.Context)) {
	s.extra.mu.Lock()
	defer s.extra.mu.Unlock()

	if s.extra.stalled == nil {
		s.extra.stalled = map[string]func(context.Context){}
	}

	if stall == nil {
		delete(s.extra.stalled, key)

		return
	}

	s.extra.stalled[key] = stall
}

// stalledReply answers a GET in two parts, with the hold between them, so that a read that is released gets the value.
func stalledReply(conn *stashConn, read stalledRead, stall func(context.Context)) (string, bool) {
	value := read.value

	if !read.found {
		return "$-1\r\n", true
	}

	half := len(value) / halves

	// a client that has gone fails the write, and the hold ends at once with the context of the connection
	//nolint:errcheck // best-effort stub teardown or simulated partial write
	_, _ = io.WriteString(conn, "$"+strconv.Itoa(len(value))+"\r\n"+value[:half])

	waitHeld(conn, stall)

	return value[half:] + "\r\n", true
}

// readOf is the value that a GET or a GETRANGE of the arguments answers.
func (s *Stub) readOf(name string, args []string) stalledRead {
	s.mu.Lock()
	value, found := s.values[args[1]]
	s.mu.Unlock()

	if name == cmdGetRange {
		value, found = rangeOf(value, args), true
	}

	return stalledRead{value: value, found: found}
}

func (c *stashConn) Read(buf []byte) (int, error) {
	c.mu.Lock()

	if len(c.stash) > 0 {
		n := copy(buf, c.stash)
		c.stash = c.stash[n:]

		c.mu.Unlock()

		return n, nil
	}

	c.mu.Unlock()

	n, err := c.Conn.Read(buf)
	if err != nil {
		return n, fmt.Errorf("stub connection: %w", err)
	}

	return n, nil
}

// watch reads the connection until it fails, and keeps what it reads: a client that pipelines sends more commands, or
// a ping, while it waits for an answer, and they are read, whole, after the answer. A failed read (the client has
// gone, or the stub closed the connection, or the deadline of [waitHeld]) ends it.
func (c *stashConn) watch() {
	buf := make([]byte, readChunk)
	read := 0

	for {
		// the watcher reports what it read once it goes on to wait for more: the hold has not ended by it
		if read > 0 {
			select {
			case c.pipelined <- read:
			default:
			}

			read = 0
		}

		got, err := c.Conn.Read(buf)
		if got > 0 {
			c.mu.Lock()
			c.stash = append(c.stash, buf[:got]...)
			c.mu.Unlock()

			read = got
		}

		if err != nil {
			return
		}
	}
}

// waitHeld calls the hold of the key of a GET, while a watcher ends its context when the client closes the connection
// (or the stub does). The deadline in the past ends the watcher before the next command is read.
func waitHeld(conn *stashConn, hold func(context.Context)) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	watched := make(chan struct{})

	go func() {
		defer close(watched)

		conn.watch()
		cancel()
	}()

	hold(ctx)

	//nolint:errcheck // best-effort socket deadline update
	_ = conn.SetReadDeadline(time.Unix(1, 0))

	<-watched

	//nolint:errcheck // best-effort socket deadline update
	_ = conn.SetReadDeadline(time.Time{})
}

// RequireAuth makes the stub refuse every command of a connection that did not authenticate with the user (empty for
// the default user) and the password: HELLO 3 AUTH or AUTH. A connection that is open keeps its login when the
// password changes, as on a real server.
func (s *Stub) RequireAuth(user, password string) {
	s.extra.mu.Lock()
	s.extra.needAuth, s.extra.user, s.extra.password = true, user, password
	s.extra.mu.Unlock()
}

// Commands is the commands the stub received, each as its arguments, in order.
func (s *Stub) Commands() [][]string {
	s.extra.mu.Lock()
	defer s.extra.mu.Unlock()

	out := make([][]string, len(s.extra.log))
	for i, args := range s.extra.log {
		out[i] = slices.Clone(args)
	}

	return out
}

// take logs the command and reads the arrangements that apply to it.
func (s *Stub) take(name string, args []string) intake {
	s.extra.mu.Lock()
	defer s.extra.mu.Unlock()

	s.extra.log = append(s.extra.log, slices.Clone(args))

	plan := intake{needAuth: s.extra.needAuth, fault: s.extra.faultCmd[name], before: s.extra.before[name]}

	switch {
	case plan.fault != "":
		s.spend(name)
	case isRead(name):
		plan.fault = s.extra.faultCmd[cmdGet] // a fault of GET is a fault of every command that reads a value
		if plan.fault != "" {
			s.spend(cmdGet)
		}
	}

	if isRead(name) && len(args) >= argsOfGet {
		plan.hold, plan.stall = s.extra.held[args[1]], s.extra.stalled[args[1]]

		if plan.fault == "" {
			plan.fault = s.extra.faultKey[args[1]]
		}
	}

	return plan
}

// isRead reports whether a command reads the value of a key: the faults, holds and stalls of a key apply to it.
// missingKey reports a read of one key that names none.
func missingKey(name string, args []string) bool { return len(args) < argsOfGet && keyed(name) }

// keyed reports the commands that read one key and have no use for a call without it.
func keyed(name string) bool {
	return name == cmdGet || name == cmdGetRange || name == cmdExists || name == cmdStrlen
}

func isRead(name string) bool { return name == cmdGet || name == cmdGetRange }

// dispatch answers one command: the login rules and the faults first, then SCAN, then what the segment providers use.
func (s *Stub) dispatch(sess *session, args []string) (string, bool) {
	name := strings.ToUpper(args[0])
	plan := s.take(name, args)

	if raw := s.answer.Load(); raw != nil {
		return *raw, *raw != ""
	}

	if plan.needAuth && !sess.authed {
		if reply, handled := s.login(sess, name, args); handled {
			return reply, true
		}
	}

	if plan.fault != "" {
		sess.failed(name)

		return plan.fault, true
	}

	if plan.before != nil {
		plan.before()
	}

	if plan.hold != nil {
		waitHeld(sess.held, plan.hold)
	}

	if plan.stall != nil {
		return stalledReply(sess.held, s.readOf(name, args), plan.stall)
	}

	if reply, handled := s.transaction(sess, name, args); handled {
		return reply, true
	}

	return s.serveCommand(name, args)
}

// serveCommand answers a command that no arrangement took.
func (s *Stub) serveCommand(name string, args []string) (string, bool) {
	// a command that names a key without one is refused, as a store refuses it
	if missingKey(name, args) {
		return replyWrongArgs, true
	}

	if t := s.extra.topology; t != nil {
		if reply, handled := t.route(s, name, args); handled {
			return reply, true
		}
	}

	switch name {
	case "COMMAND":
		return "*0\r\n", true // no command table: a client that asks does without
	case "SCAN":
		return s.scan(args), true
	case cmdGet:
		if reply, handled := s.getWrongType(args); handled {
			return reply, true
		}
	case cmdStrlen:
		return s.strlen(args), true
	case cmdGetRange:
		return s.getrange(args), true
	case cmdExists:
		return s.exists(args), true
	}

	if reply, handled := s.zsetCommand(name, args); handled {
		return reply, true
	}

	return s.reply(args)
}

// getrange answers GETRANGE key start end: the bytes from start to end, both included; an empty string for a key
// that is not there; WRONGTYPE for a set.
func (s *Stub) getrange(args []string) string {
	if len(args) < argsOfRange {
		return "-ERR wrong number of arguments for 'getrange' command\r\n"
	}

	if reply, handled := s.getWrongType(args); handled {
		return reply
	}

	value := s.readOf(cmdGetRange, args).value

	return bulk(value)
}

// rangeOf is the bytes of value that GETRANGE key start end names.
func rangeOf(value string, args []string) string {
	start, errStart := strconv.Atoi(args[2])
	end, errEnd := strconv.Atoi(args[3])

	if errStart != nil || errEnd != nil || start < 0 || end < start || start >= len(value) {
		return ""
	}

	return value[start : min(end, len(value)-1)+1]
}

// exists answers EXISTS key: one for a string or a set, zero for a key that is not there.
func (s *Stub) exists(args []string) string {
	s.mu.Lock()
	_, isString := s.values[args[1]]
	_, isSet := s.sets[args[1]]
	_, isZSet := s.zsets[args[1]]
	s.mu.Unlock()

	return ":" + strconv.Itoa(boolInt(isString || isSet || isZSet)) + "\r\n"
}

// strlen answers STRLEN: the length of the string, zero for a key that is not there, WRONGTYPE for a set.
func (s *Stub) strlen(args []string) string {
	if reply, handled := s.getWrongType(args); handled {
		return reply
	}

	s.mu.Lock()
	value := s.values[args[1]]
	s.mu.Unlock()

	return ":" + strconv.Itoa(len(value)) + "\r\n"
}

func (s *Stub) getWrongType(args []string) (string, bool) {
	s.mu.Lock()
	_, isSet := s.sets[args[1]]
	_, isZSet := s.zsets[args[1]]
	s.mu.Unlock()

	if isSet || isZSet {
		return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n", true
	}

	return "", false
}

// login handles the commands of a connection that has not authenticated; handled is false when the command passed.
func (s *Stub) login(sess *session, name string, args []string) (string, bool) {
	user, password, given := "", "", false

	switch {
	case name == cmdHello && len(args) >= helloAuthLen && strings.EqualFold(args[helloAuthAt], "AUTH"):
		user, password, given = args[helloAuthAt+1], args[helloAuthAt+2], true
	case name == cmdAuth && len(args) == argsOfGet:
		user, password, given = "default", args[1], true
	case name == cmdAuth && len(args) > argsOfGet:
		user, password, given = args[1], args[2], true
	case name == cmdHello:
		return "-NOAUTH HELLO must be called with the client already authenticated\r\n", true
	}

	if !given {
		return "-NOAUTH Authentication required.\r\n", true
	}

	s.extra.mu.Lock()
	wantUser, wantPassword := s.extra.user, s.extra.password
	s.extra.mu.Unlock()

	if wantUser == "" {
		wantUser = "default"
	}

	if user != wantUser || password != wantPassword {
		return "-WRONGPASS invalid username-password pair or user is disabled.\r\n", true
	}

	sess.authed = true

	return "", false
}

// scanArgs reads SCAN cursor [MATCH pattern] [COUNT n]; the second result is the error reply of a bad command.
func scanArgs(args []string) (scanRequest, string) {
	if len(args) < argsOfGet {
		return scanRequest{}, replyWrongArgs
	}

	cursor, err := strconv.Atoi(args[1])
	if err != nil || cursor < 0 {
		return scanRequest{}, "-ERR invalid cursor\r\n"
	}

	req := scanRequest{pattern: "*", cursor: cursor, count: defaultScanCount}

	for i := scanArgsFirst; i+1 < len(args); i += 2 {
		switch strings.ToUpper(args[i]) {
		case "MATCH":
			req.pattern = args[i+1]
		case "COUNT":
			req.count, err = strconv.Atoi(args[i+1])
			if err != nil || req.count < 1 {
				return scanRequest{}, "-ERR syntax error\r\n"
			}
		}
	}

	return req, ""
}

// scan answers SCAN over the string keys and the sets: the cursor is the position in the sorted keys, so a listing is
// the same one on every call, and a key that is added or removed between two calls moves the later ones, as it may on a
// server.
func (s *Stub) scan(args []string) string {
	req, bad := scanArgs(args)
	if bad != "" {
		return bad
	}

	s.mu.Lock()
	keys := slices.Collect(maps.Keys(s.values))
	keys = slices.AppendSeq(keys, maps.Keys(s.sets))
	keys = slices.AppendSeq(keys, maps.Keys(s.zsets))
	s.mu.Unlock()

	slices.Sort(keys)

	cursor := min(req.cursor, len(keys))
	end := cursor + min(req.count, len(keys)-cursor) // not cursor+count: a count near the integer range wraps
	matcher := globRegexp(req.pattern)

	var matched []string

	for _, key := range keys[cursor:end] {
		if matcher != nil && matcher.MatchString(key) {
			matched = append(matched, key)
		}
	}

	next := end
	if end >= len(keys) {
		next = 0
	}

	var out strings.Builder

	_, _ = out.WriteString("*2\r\n" + bulk(strconv.Itoa(next)) + "*" + strconv.Itoa(len(matched)) + "\r\n")

	for _, key := range matched {
		_, _ = out.WriteString(bulk(key))
	}

	return out.String()
}

func bulk(value string) string { return "$" + strconv.Itoa(len(value)) + "\r\n" + value + "\r\n" }

// globRegexp is the pattern of MATCH (* ? [set] [^set] and \ to take the next character as it is) as a regular
// expression over the whole key; nil for a pattern that is none (a set that is not closed).
func globRegexp(pattern string) *regexp.Regexp {
	var out strings.Builder

	_, _ = out.WriteString("(?s)^")

	runes := []rune(pattern)

	for i := 0; i < len(runes); i++ {
		switch char := runes[i]; char {
		case '*':
			_, _ = out.WriteString(".*")
		case '?':
			_, _ = out.WriteString(".")
		case '[':
			class, end := globClass(runes, i+1)
			_, _ = out.WriteString(class)

			i = end
		case '\\':
			i = min(i+1, len(runes)-1)

			_, _ = out.WriteString(regexp.QuoteMeta(string(runes[i])))
		default:
			_, _ = out.WriteString(regexp.QuoteMeta(string(char)))
		}
	}

	_, _ = out.WriteString("$")

	matcher, err := regexp.Compile(out.String())
	if err != nil {
		return nil
	}

	return matcher
}

// globClass is the set that starts at from (after its "[") as a class of a regular expression, and where its "]" is.
func globClass(pattern []rune, from int) (string, int) {
	var out strings.Builder

	_, _ = out.WriteString("[")

	i := from
	if i < len(pattern) && pattern[i] == '^' {
		_, _ = out.WriteString("^")

		i++
	}

	for ; i < len(pattern) && pattern[i] != ']'; i++ {
		if pattern[i] == '\\' && i+1 < len(pattern) {
			i++

			_, _ = out.WriteString(`\`)
		}

		_, _ = out.WriteRune(pattern[i])
	}

	_, _ = out.WriteString("]")

	return out.String(), i
}
