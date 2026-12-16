package dialtest

import (
	"cmp"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// The arguments of the sorted set commands that the stub reads by position.
const (
	argsOfZAdd   = 4 // ZADD key score member
	argsOfZRange = 4 // ZRANGEBYSCORE key min max
	argsOfZKey   = 2 // ZCARD key
	msPerSecond  = 1000
	usPerMilli   = 1000
	pairLen      = 2
)

const (
	cmdExec        = "EXEC"
	replyWrongArgs = "-ERR wrong number of arguments\r\n"
	replySyntax    = "-ERR syntax error\r\n"
	replyWrongType = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
)

// PutMember sets the score of a member of the sorted set at key, as ZADD does, and makes the key a sorted set.
func (s *Stub) PutMember(key, member string, score int64) {
	if s.extra.topology != nil {
		s = s.extra.topology.owner(key)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.storeMember(key, member, score)
}

func (s *Stub) storeMember(key, member string, score int64) {
	if s.zsets == nil {
		s.zsets = map[string]map[string]int64{}
	}

	if s.zsets[key] == nil {
		s.zsets[key] = map[string]int64{}
	}

	s.zsets[key][member] = score
}

// DropMember removes a member from the sorted set at key, as ZREM does; the key goes with its last member.
func (s *Stub) DropMember(key, member string) {
	if s.extra.topology != nil {
		s = s.extra.topology.owner(key)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.removeMember(key, member)
}

func (s *Stub) removeMember(key, member string) int {
	members := s.zsets[key]
	if _, ok := members[member]; !ok {
		return 0
	}

	delete(members, member)

	if len(members) == 0 {
		delete(s.zsets, key)
	}

	return 1
}

// SetTime sets the answer of TIME, in Unix milliseconds. Zero (the start) answers with the clock of the process.
func (s *Stub) SetTime(ms int64) { s.storeTime.Store(ms) }

// SetReplica makes ROLE answer as a replica (slave) does, or as a primary (master) again.
func (s *Stub) SetReplica(replica bool) { s.replica.Store(replica) }

// transaction handles MULTI, EXEC and the commands queued between them: the queue runs at EXEC under one lock of the
// store, so that no write lands between two of its commands.
func (s *Stub) transaction(sess *session, name string, args []string) (string, bool) {
	switch {
	case name == "MULTI":
		sess.inTx, sess.queue, sess.aborted = true, nil, false

		return "+OK\r\n", true
	case name == cmdExec && !sess.inTx:
		return "-ERR EXEC without MULTI\r\n", true
	case name == cmdExec:
		queue, aborted := sess.queue, sess.aborted
		sess.inTx, sess.queue, sess.aborted = false, nil, false

		if aborted {
			return "-EXECABORT Transaction discarded because of previous errors.\r\n", true
		}

		s.mu.Lock()
		defer s.mu.Unlock()

		var out strings.Builder

		_, _ = out.WriteString("*" + strconv.Itoa(len(queue)) + "\r\n")

		for _, one := range queue {
			queued := strings.ToUpper(one[0])

			if fault := s.execFault(queued); fault != "" {
				_, _ = out.WriteString(fault)

				continue
			}

			reply, handled := s.zsetLocked(queued, one)
			if !handled {
				reply, handled = s.segmentReadLocked(queued, one)
			}

			if !handled {
				reply = "-ERR unknown command\r\n"
			}

			_, _ = out.WriteString(reply)
		}

		return out.String(), true
	case sess.inTx:
		sess.queue = append(sess.queue, args)

		return "+QUEUED\r\n", true
	}

	return "", false
}

// segmentReadLocked answers the two commands that a segment lookup queues in its transaction: SMISMEMBER and EXISTS.
// The caller holds the lock of the store.
func (s *Stub) segmentReadLocked(name string, args []string) (string, bool) {
	// a command that is cut short is refused when it runs, as a store refuses it
	if len(args) < argsOfGet || name == cmdSMIsMember && len(args) <= beforeMembers {
		return replyWrongArgs, name == cmdSMIsMember || name == cmdExists
	}

	switch name {
	case cmdSMIsMember:
		_, isString := s.values[args[1]]
		_, isZSet := s.zsets[args[1]]

		if isString || isZSet {
			return "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n", true
		}

		var out strings.Builder

		_, _ = out.WriteString("*" + strconv.Itoa(len(args)-beforeMembers) + "\r\n")

		for _, member := range args[beforeMembers:] {
			_, _ = out.WriteString(":" + strconv.Itoa(boolInt(s.sets[args[1]][member])) + "\r\n")
		}

		return out.String(), true
	case cmdExists:
		_, isString := s.values[args[1]]
		_, isSet := s.sets[args[1]]
		_, isZSet := s.zsets[args[1]]

		return ":" + strconv.Itoa(boolInt(isString || isSet || isZSet)) + "\r\n", true
	}

	return "", false
}

// zsetCommand answers the sorted set commands and TIME outside a transaction.
func (s *Stub) zsetCommand(name string, args []string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.zsetLocked(name, args)
}

// zsetLocked answers one sorted set command; the caller holds the lock of the store.
func (s *Stub) zsetLocked(name string, args []string) (string, bool) {
	switch name {
	case "ZADD":
		return s.zadd(args), true
	case "ZREM":
		return s.zrem(args), true
	case "ZCARD":
		if len(args) != argsOfZKey {
			return replyWrongArgs, true
		}

		if s.notSorted(args[1]) {
			return replyWrongType, true
		}

		return ":" + strconv.Itoa(len(s.zsets[args[1]])) + "\r\n", true
	case "ZRANGEBYSCORE":
		return s.zrangebyscore(args), true
	case "ROLE":
		if s.replica.Load() {
			return "*5\r\n" + bulk("slave") + bulk("127.0.0.1") + ":6379\r\n" + bulk("connected") + ":0\r\n", true
		}

		return "*3\r\n" + bulk("master") + ":0\r\n*0\r\n", true
	case "TIME":
		millis := s.storeTime.Load()
		if millis == 0 {
			millis = clock.Now().UnixMilli()
		}

		return "*2\r\n" + bulk(strconv.FormatInt(millis/msPerSecond, 10)) +
			bulk(strconv.FormatInt(millis%msPerSecond*usPerMilli, 10)), true
	}

	return "", false
}

// notSorted tells whether the key holds a string or a plain set: the wrong kind of value for a sorted set command. The
// caller holds the lock of the store.
func (s *Stub) notSorted(key string) bool {
	_, isString := s.values[key]
	_, isSet := s.sets[key]

	return isString || isSet
}

func (s *Stub) zadd(args []string) string {
	if len(args) < argsOfZAdd || len(args)%pairLen != 0 {
		return replyWrongArgs
	}

	added := 0

	for i := 2; i+1 < len(args); i += pairLen {
		score, err := strconv.ParseInt(args[i], 10, 64)
		if err != nil {
			return "-ERR value is not a valid float\r\n"
		}

		if _, had := s.zsets[args[1]][args[i+1]]; !had {
			added++
		}

		s.storeMember(args[1], args[i+1], score)
	}

	return ":" + strconv.Itoa(added) + "\r\n"
}

func (s *Stub) zrem(args []string) string {
	if len(args) < argsOfZKey+1 {
		return replyWrongArgs
	}

	removed := 0
	for _, member := range args[2:] {
		removed += s.removeMember(args[1], member)
	}

	return ":" + strconv.Itoa(removed) + "\r\n"
}

// bound reads a score bound: a number, "-inf", "+inf" and a number after "(" for an exclusive one.
func bound(text string) (float64, bool, bool) {
	exclusive := strings.HasPrefix(text, "(")
	text = strings.TrimPrefix(text, "(")

	switch text {
	case "-inf":
		return math.Inf(-1), exclusive, true
	case "+inf", "inf":
		return math.Inf(1), exclusive, true
	}

	value, err := strconv.ParseFloat(text, 64)

	return value, exclusive, err == nil
}

// scoreRange is the range of a ZRANGEBYSCORE: its bounds, which of them are open, and whether the scores are asked.
type scoreRange struct {
	low, high         float64
	lowOpen, highOpen bool
	withScores        bool
}

func (r scoreRange) has(score int64) bool {
	value := float64(score)

	return value >= r.low && value <= r.high && !(r.lowOpen && value == r.low) && !(r.highOpen && value == r.high)
}

// rangeOfArgs reads min, max and WITHSCORES; the error is the reply of the server.
func rangeOfArgs(args []string) (scoreRange, string) {
	low, lowOpen, okLow := bound(args[2])
	high, highOpen, okHigh := bound(args[3])

	if !okLow || !okHigh {
		return scoreRange{}, "-ERR min or max is not a float\r\n"
	}

	withScores := len(args) > argsOfZRange && strings.EqualFold(args[argsOfZRange], "WITHSCORES")
	if len(args) > argsOfZRange && !withScores {
		return scoreRange{}, replySyntax
	}

	return scoreRange{low: low, high: high, lowOpen: lowOpen, highOpen: highOpen, withScores: withScores}, ""
}

// scored is a member with its score.
type scored struct {
	member string
	score  int64
}

// zrangebyscore answers ZRANGEBYSCORE key min max [WITHSCORES]: the members in the range ordered by score and then by
// name, each with its score as a pair when asked.
func (s *Stub) zrangebyscore(args []string) string {
	if len(args) < argsOfZRange {
		return replyWrongArgs
	}

	if s.notSorted(args[1]) {
		return replyWrongType
	}

	want, bad := rangeOfArgs(args)
	if bad != "" {
		return bad
	}

	var found []scored

	for member, score := range s.zsets[args[1]] {
		if want.has(score) {
			found = append(found, scored{member: member, score: score})
		}
	}

	slices.SortFunc(found, func(a, b scored) int {
		if a.score != b.score {
			return cmp.Compare(a.score, b.score)
		}

		return strings.Compare(a.member, b.member)
	})

	var out strings.Builder

	_, _ = out.WriteString("*" + strconv.Itoa(len(found)) + "\r\n")

	for _, one := range found {
		if want.withScores {
			_, _ = out.WriteString("*2\r\n" + bulk(one.member) + "," + strconv.FormatInt(one.score, 10) + "\r\n")
		} else {
			_, _ = out.WriteString(bulk(one.member))
		}
	}

	return out.String()
}

// failed notes that a command got a fault as its answer: inside a transaction the transaction is discarded at EXEC,
// and a faulted EXEC ends it.
func (sess *session) failed(name string) {
	switch {
	case name == cmdExec:
		sess.inTx, sess.queue, sess.aborted = false, nil, false
	case sess.inTx && name != "MULTI":
		sess.aborted = true
	}
}
