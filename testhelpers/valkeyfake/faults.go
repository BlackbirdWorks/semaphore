package valkeyfake

import (
	"fmt"
	"strings"
)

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

// DropMember removes a member from the sorted set at key.
func (s *Store) DropMember(key, member string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if held := s.data[key]; held != nil {
		delete(held.zset, member)
	}
}

func (s *Store) rejection() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.rejectAll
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
