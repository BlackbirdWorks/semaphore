package valkeyfake

import (
	"maps"
	"math"
	"path"
	"slices"
	"strconv"
	"strings"
)

// wordsWithKey is the words of a command that takes a key and nothing else: the command and the key.
const wordsWithKey = 2

// zeroReply is the integer 0.
const zeroReply = ":0\r\n"

// oneReply is the integer 1.
const oneReply = ":1\r\n"

// scoreRange is the bounds of a ZRANGEBYSCORE.
type scoreRange struct {
	low, high         int64
	lowOpen, highOpen bool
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
		//nolint:errcheck // discards recovered panic value in defer
		defer func() { _ = recover() }()

		reply = s.apply(name, args)
	}()

	return reply
}

// minArgs is the fewest words (the command included) that the command of the stub takes, as a server counts them.
func minArgs(name string) int {
	switch name {
	case "GET", "EXISTS", "PERSIST", "SCAN":
		return wordsWithKey
	case cmdSet, "EXPIREAT", "HMGET", "HSCAN", "ZMSCORE", "ZSCAN", "ZSCORE", "ZRANK":
		return wordsWithKey + 1
	case "HINCRBY", "ZADD", "ZREMRANGEBYSCORE", "ZRANGEBYSCORE", "ZRANGE", "ZCOUNT":
		return wordsWithKey + wordsWithKey
	default:
		return 1
	}
}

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
	case "SCAN":
		return s.scan(args)
	case "ZRANGE":
		return s.zrange(args)
	case "ZSCORE":
		return s.zscore(args)
	case "ZRANK":
		return s.zrank(args)
	case "ZCOUNT":
		return s.zcount(args)
	}

	return s.applySetRead(name, args)
}

// applySetRead answers the reads of a set that the start probe of a segment store sends. The fake holds no sets: every
// set reads as one that does not exist.
func (*Store) applySetRead(name string, args []string) string {
	switch name {
	case "SCARD":
		return integer(0)
	case "SMISMEMBER":
		members := max(len(args)-wordsWithKey, 0)

		return "*" + strconv.Itoa(members) + "\r\n" + strings.Repeat(integer(0), members)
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

	//nolint:errcheck // in-memory valkey fake validates args upstream
	n, _ := strconv.ParseInt(args[3], 10, 64)
	held.hash[args[2]] += n

	return ":" + strconv.FormatInt(held.hash[args[2]], 10) + "\r\n"
}

// set is SET key value [EX seconds | EXAT unix-seconds]: the options that the exporter sends.
func (s *Store) set(args []string) string {
	held := s.get(args[1])
	held.text = args[2]
	held.expireAt = 0

	for i := 3; i+1 < len(args); i += 2 {
		//nolint:errcheck // in-memory valkey fake validates args upstream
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

	//nolint:errcheck // in-memory valkey fake validates args upstream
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
		//nolint:errcheck // in-memory valkey fake validates args upstream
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

	//nolint:errcheck // in-memory valkey fake validates args upstream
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
	//nolint:errcheck // in-memory valkey fake validates args upstream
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

// scan is SCAN cursor [MATCH pattern]: the keys of the whole keyspace that match, in one page of ScanPage keys.
func (s *Store) scan(args []string) string {
	pattern := "*"

	for i := 2; i+1 < len(args); i++ {
		if strings.EqualFold(args[i], "MATCH") {
			pattern = args[i+1]
		}
	}

	keys := make([]string, 0, len(s.data))

	for key := range s.data {
		matched, err := path.Match(pattern, key)
		if err == nil && matched {
			keys = append(keys, key)
		}
	}

	slices.Sort(keys)

	//nolint:errcheck // in-memory valkey fake validates args upstream
	cursor, _ := strconv.Atoi(args[1])
	end := min(cursor+ScanPage, len(keys))

	next := end
	if end >= len(keys) {
		next = 0
	}

	var out strings.Builder

	_, _ = out.WriteString("*2\r\n" + bulk(strconv.Itoa(next)) + "*" + strconv.Itoa(end-cursor) + "\r\n")

	for _, key := range keys[min(cursor, len(keys)):end] {
		_, _ = out.WriteString(bulk(key))
	}

	return out.String()
}

func (s *Store) hscan(args []string) string {
	held := s.data[args[1]]
	if held == nil {
		return "*2\r\n" + bulk("0") + "*0\r\n"
	}

	members := slices.AppendSeq(make([]string, 0, len(held.hash)), maps.Keys(held.hash))

	slices.Sort(members)

	return scanReply(args, members, func(m string) string { return strconv.FormatInt(held.hash[m], 10) })
}

func (s *Store) zscan(args []string) string {
	held := s.data[args[1]]
	if held == nil {
		return "*2\r\n" + bulk("0") + "*0\r\n"
	}

	members := slices.AppendSeq(make([]string, 0, len(held.zset)), maps.Keys(held.zset))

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

	//nolint:errcheck // in-memory valkey fake validates args upstream
	offset, _ := strconv.Atoi(args[6])
	//nolint:errcheck // in-memory valkey fake validates args upstream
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
