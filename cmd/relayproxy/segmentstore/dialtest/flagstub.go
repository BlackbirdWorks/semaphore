package dialtest

import (
	"context"
	"io"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// defaultScanCount is the number of keys one SCAN returns when the command has no COUNT.
const defaultScanCount = 10

// The arguments of a command that the stub reads by position.
const (
	argsOfGet     = 2 // GET key
	scanArgsFirst = 2 // SCAN cursor [MATCH pattern] [COUNT n]
	helloAuthAt   = 2 // HELLO 3 AUTH user password
	helloAuthLen  = 5
	halves        = 2 // a value is answered in two halves
)

// extras is what the tests of a flag source arrange on a [Stub]: the string keyspace, per-key and per-command faults,
// credentials, and the log of the commands it received. Its zero value does nothing.
type extras struct {
	faultKey map[string]string
	faultCmd map[string]string
	held     map[string]func(context.Context)
	stalled  map[string]func(context.Context)
	user     string
	password string
	needAuth bool
	log      [][]string
	topology *topology
	mu       sync.Mutex
}

// session is the state of one connection.
type session struct{ authed bool }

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

// Delete removes a key, as DEL does.
func (s *Stub) Delete(key string) {
	s.mu.Lock()
	delete(s.values, key)
	delete(s.sets, key)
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

		return
	}

	s.extra.faultCmd[strings.ToUpper(name)] = raw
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
func (s *Stub) stalledReply(conn net.Conn, key string, stall func(context.Context)) (string, bool) {
	s.mu.Lock()
	value, found := s.values[key]
	s.mu.Unlock()

	if !found {
		return "$-1\r\n", true
	}

	half := len(value) / halves

	// a client that has gone fails the write, and the hold ends at once with the context of the connection
	_, _ = io.WriteString(conn, "$"+strconv.Itoa(len(value))+"\r\n"+value[:half])

	waitHeld(conn, stall)

	return value[half:] + "\r\n", true
}

// waitHeld calls the hold of the key of a GET, while a watcher ends its context when the client closes the connection.
// The client sends nothing while it waits for the answer, so the watcher is the only reader of the connection, and the
// deadline in the past ends it before the next command is read.
func waitHeld(conn net.Conn, hold func(context.Context)) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	watched := make(chan struct{})

	go func() {
		defer close(watched)

		var one [1]byte

		_, _ = conn.Read(one[:])

		cancel()
	}()

	hold(ctx)

	_ = conn.SetReadDeadline(time.Unix(1, 0))

	<-watched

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

// dispatch answers one command: the faults and the login rules first, then SCAN, then what the segment providers use.
func (s *Stub) dispatch(conn net.Conn, sess *session, args []string) (string, bool) {
	name := strings.ToUpper(args[0])

	s.extra.mu.Lock()
	s.extra.log = append(s.extra.log, slices.Clone(args))
	needAuth := s.extra.needAuth
	fault, faulted := s.extra.faultCmd[name]
	hold := s.holdOf(name, args)

	var stall func(context.Context)
	if name == "GET" && len(args) >= argsOfGet {
		stall = s.extra.stalled[args[1]]
	}

	var keyFault string
	if name == "GET" && len(args) >= argsOfGet {
		keyFault = s.extra.faultKey[args[1]]
	}
	s.extra.mu.Unlock()

	if raw := s.answer.Load(); raw != nil {
		return *raw, *raw != ""
	}

	if needAuth && !sess.authed {
		if reply, handled := s.login(sess, name, args); handled {
			return reply, true
		}
	}

	switch {
	case faulted:
		return fault, true
	case keyFault != "":
		return keyFault, true
	}

	if hold != nil {
		waitHeld(conn, hold)
	}

	if stall != nil {
		return s.stalledReply(conn, args[1], stall)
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
	case "GET":
		if reply, handled := s.getWrongType(args); handled {
			return reply, true
		}
	}

	return s.reply(args)
}

// holdOf is the hold of a GET; s.extra.mu is held.
func (s *Stub) holdOf(name string, args []string) func(context.Context) {
	if name != "GET" || len(args) < argsOfGet {
		return nil
	}

	return s.extra.held[args[1]]
}

func (s *Stub) getWrongType(args []string) (string, bool) {
	s.mu.Lock()
	_, isSet := s.sets[args[1]]
	s.mu.Unlock()

	if isSet {
		return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n", true
	}

	return "", false
}

// login handles the commands of a connection that has not authenticated; handled is false when the command passed.
func (s *Stub) login(sess *session, name string, args []string) (string, bool) {
	user, password, given := "", "", false

	switch {
	case name == "HELLO" && len(args) >= helloAuthLen && strings.EqualFold(args[helloAuthAt], "AUTH"):
		user, password, given = args[helloAuthAt+1], args[helloAuthAt+2], true
	case name == "AUTH" && len(args) == argsOfGet:
		user, password, given = "default", args[1], true
	case name == "AUTH" && len(args) > argsOfGet:
		user, password, given = args[1], args[2], true
	case name == "HELLO":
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

// scan answers SCAN cursor [MATCH pattern] [COUNT n] over the string keys and the sets: the cursor is the position in
// the sorted keys, so a listing is the same one on every call, and a key that is added or removed between two calls
// moves the later ones, as it may on a server.
func (s *Stub) scan(args []string) string {
	cursor, err := strconv.Atoi(args[1])
	if err != nil || cursor < 0 {
		return "-ERR invalid cursor\r\n"
	}

	pattern, count := "*", defaultScanCount

	for i := scanArgsFirst; i+1 < len(args); i += 2 {
		switch strings.ToUpper(args[i]) {
		case "MATCH":
			pattern = args[i+1]
		case "COUNT":
			count, err = strconv.Atoi(args[i+1])
			if err != nil || count < 1 {
				return "-ERR syntax error\r\n"
			}
		}
	}

	s.mu.Lock()
	keys := make([]string, 0, len(s.values)+len(s.sets))

	for key := range s.values {
		keys = append(keys, key)
	}

	for key := range s.sets {
		keys = append(keys, key)
	}
	s.mu.Unlock()

	slices.Sort(keys)

	end := min(cursor+count, len(keys))
	if cursor > len(keys) {
		cursor = len(keys)
	}

	var matched []string

	for _, key := range keys[cursor:end] {
		if globMatch(pattern, key) {
			matched = append(matched, key)
		}
	}

	next := end
	if end >= len(keys) {
		next = 0
	}

	var out strings.Builder

	out.WriteString("*2\r\n")
	out.WriteString(bulk(strconv.Itoa(next)))
	out.WriteString("*" + strconv.Itoa(len(matched)) + "\r\n")

	for _, key := range matched {
		out.WriteString(bulk(key))
	}

	return out.String()
}

func bulk(value string) string { return "$" + strconv.Itoa(len(value)) + "\r\n" + value + "\r\n" }

// globMatch is the pattern of MATCH: * and ? and [set] with ranges and ^, and \ to take the next byte as it is.
func globMatch(pattern, text string) bool {
	for len(pattern) > 0 {
		switch pattern[0] {
		case '*':
			for len(pattern) > 1 && pattern[1] == '*' {
				pattern = pattern[1:]
			}

			if len(pattern) == 1 {
				return true
			}

			for i := 0; i <= len(text); i++ {
				if globMatch(pattern[1:], text[i:]) {
					return true
				}
			}

			return false
		case '?':
			if text == "" {
				return false
			}

			pattern, text = pattern[1:], text[1:]
		case '[':
			if text == "" {
				return false
			}

			ok, rest := matchSet(pattern[1:], text[0])
			if !ok {
				return false
			}

			pattern, text = rest, text[1:]
		case '\\':
			if len(pattern) > 1 {
				pattern = pattern[1:]
			}

			if text == "" || pattern[0] != text[0] {
				return false
			}

			pattern, text = pattern[1:], text[1:]
		default:
			if text == "" || pattern[0] != text[0] {
				return false
			}

			pattern, text = pattern[1:], text[1:]
		}
	}

	return text == ""
}

// matchSet matches one byte against the set that starts after its "[", and returns what is left of the pattern after
// its "]".
func matchSet(pattern string, char byte) (bool, string) {
	negate := len(pattern) > 0 && pattern[0] == '^'
	if negate {
		pattern = pattern[1:]
	}

	matched := false

	for len(pattern) > 0 && pattern[0] != ']' {
		switch {
		case pattern[0] == '\\' && len(pattern) > 1:
			matched = matched || pattern[1] == char
			pattern = pattern[2:]
		case len(pattern) > 2 && pattern[1] == '-' && pattern[2] != ']':
			low, high := pattern[0], pattern[2]
			if low > high {
				low, high = high, low
			}

			matched = matched || (char >= low && char <= high)
			pattern = pattern[3:]
		default:
			matched = matched || pattern[0] == char
			pattern = pattern[1:]
		}
	}

	if len(pattern) > 0 {
		pattern = pattern[1:]
	}

	return matched != negate, pattern
}
