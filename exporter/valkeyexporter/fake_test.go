package valkeyexporter_test

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

var errProtocol = errors.New("not a command")

// entry is what a key holds: the state both the fake and a real server are read into.
type entry struct {
	hash     map[string]int64
	zset     map[string]int64
	expireAt int64
}

// fault is what the fake does to the next data command it receives.
type fault int

const (
	faultNone  fault = iota
	faultError       // answers -ERR boom
	faultClose       // closes the connection without an answer
	faultHang        // reads and never answers
)

// fakeStore is a loopback store with the six commands of the exporter, with the semantics of the real ones (ZADD GT,
// HINCRBY, EXPIREAT, ZREMRANGEBYSCORE). The real server is the judge in the docker tests; this one lets the untagged
// tests pin the commands and the keys without a container.
type fakeStore struct {
	ln      net.Listener
	done    chan struct{}
	data    map[string]*entry
	conns   map[net.Conn]struct{}
	log     []string
	wg      sync.WaitGroup
	mu      sync.Mutex
	nextErr fault
	// skip is how many data commands pass before the fault applies.
	skip int
}

func startFake(t *testing.T) *fakeStore {
	t.Helper()

	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	fake := &fakeStore{ln: ln, done: make(chan struct{}), data: map[string]*entry{}, conns: map[net.Conn]struct{}{}}

	fake.wg.Go(fake.accept)
	t.Cleanup(func() {
		close(fake.done)
		_ = ln.Close()

		fake.mu.Lock()
		for conn := range fake.conns {
			_ = conn.Close()
		}
		fake.mu.Unlock()

		fake.wg.Wait()
	})

	return fake
}

func (f *fakeStore) addr() string { return f.ln.Addr().String() }

// inject makes the data command after skip others do what fault says.
func (f *fakeStore) inject(next fault, skip int) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.nextErr, f.skip = next, skip
}

// commands is the log of the data commands, as one line each.
func (f *fakeStore) commands() []string {
	f.mu.Lock()
	defer f.mu.Unlock()

	return slices.Clone(f.log)
}

func (f *fakeStore) snapshot() map[string]entry {
	f.mu.Lock()
	defer f.mu.Unlock()

	out := map[string]entry{}

	for key, e := range f.data {
		out[key] = entry{hash: copyMap(e.hash), zset: copyMap(e.zset), expireAt: e.expireAt}
	}

	return out
}

func copyMap(in map[string]int64) map[string]int64 {
	if in == nil {
		return nil
	}

	out := make(map[string]int64, len(in))
	for k, v := range in {
		out[k] = v
	}

	return out
}

func (f *fakeStore) accept() {
	for {
		conn, err := f.ln.Accept()
		if err != nil {
			return
		}

		f.mu.Lock()
		f.conns[conn] = struct{}{}
		f.mu.Unlock()

		f.wg.Go(func() { f.serve(conn) })
	}
}

func (f *fakeStore) serve(conn net.Conn) {
	defer conn.Close()

	reader := bufio.NewReader(conn)

	for {
		args, err := readCommand(reader)
		if err != nil {
			return
		}

		reply, keep := f.dispatch(args)
		if !keep {
			return
		}

		_, err = io.WriteString(conn, reply)
		if err != nil {
			return
		}
	}
}

func (f *fakeStore) dispatch(args []string) (string, bool) {
	name := strings.ToUpper(args[0])

	switch name {
	case "HELLO":
		if len(args) > 1 && args[1] == "2" {
			return "*2\r\n$6\r\nserver\r\n$6\r\nvalkey\r\n", true
		}

		return "%1\r\n+server\r\n+valkey\r\n", true
	case "CLIENT", "SELECT", "AUTH":
		return "+OK\r\n", true
	case "CLUSTER":
		return "-ERR This instance has cluster support disabled\r\n", true
	case "PING":
		return "+PONG\r\n", true
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	f.log = append(f.log, strings.Join(args, " "))

	if f.nextErr != faultNone {
		if f.skip > 0 {
			f.skip--
		} else {
			applied := f.nextErr
			f.nextErr = faultNone

			switch applied {
			case faultError:
				return "-ERR boom\r\n", true
			case faultClose:
				return "", false
			case faultHang:
				f.mu.Unlock()
				<-f.done
				f.mu.Lock()

				return "", false
			case faultNone:
			}
		}
	}

	return f.apply(name, args), true
}

func (f *fakeStore) get(key string) *entry {
	e := f.data[key]
	if e == nil {
		e = &entry{}
		f.data[key] = e
	}

	return e
}

func (f *fakeStore) apply(name string, args []string) string {
	switch name {
	case "HINCRBY":
		e := f.get(args[1])
		if e.hash == nil {
			e.hash = map[string]int64{}
		}

		n, _ := strconv.ParseInt(args[3], 10, 64)
		e.hash[args[2]] += n

		return ":" + strconv.FormatInt(e.hash[args[2]], 10) + "\r\n"
	case "EXPIREAT":
		e, ok := f.data[args[1]]
		if !ok {
			return ":0\r\n"
		}

		e.expireAt, _ = strconv.ParseInt(args[2], 10, 64)
		if e.expireAt <= now().Unix() {
			delete(f.data, args[1]) // a time in the past deletes the key, as on a real server
		}

		return ":1\r\n"
	case "ZADD":
		if !strings.EqualFold(args[2], "GT") {
			return "-ERR the fake takes ZADD GT only\r\n"
		}

		e := f.get(args[1])
		if e.zset == nil {
			e.zset = map[string]int64{}
		}

		added := 0

		for i := 3; i+1 < len(args); i += 2 {
			score, _ := strconv.ParseInt(args[i], 10, 64)

			old, exists := e.zset[args[i+1]]
			if !exists {
				added++
			}

			if !exists || score > old {
				e.zset[args[i+1]] = score
			}
		}

		return ":" + strconv.Itoa(added) + "\r\n"
	case "ZREMRANGEBYSCORE":
		e, ok := f.data[args[1]]
		if !ok {
			return ":0\r\n"
		}

		return f.pruneZSet(e, args[2], args[3])
	}

	return "-ERR unknown command\r\n"
}

func (f *fakeStore) pruneZSet(e *entry, lo, hi string) string {
	if lo != "-inf" || !strings.HasPrefix(hi, "(") {
		return "-ERR the fake takes -inf and an exclusive bound only\r\n"
	}

	limit, _ := strconv.ParseInt(hi[1:], 10, 64)
	removed := 0

	for member, score := range e.zset {
		if score < limit {
			delete(e.zset, member)

			removed++
		}
	}

	if len(e.zset) == 0 {
		for key, held := range f.data {
			if held == e {
				delete(f.data, key) // an empty sorted set is no key
			}
		}
	}

	return ":" + strconv.Itoa(removed) + "\r\n"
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
		header, err := reader.ReadString('\n')
		if err != nil {
			return nil, fmt.Errorf("read: %w", err)
		}

		size, err := strconv.Atoi(strings.TrimSpace(header[1:]))
		if err != nil || size < 0 {
			return nil, errProtocol
		}

		buf := make([]byte, size+2)

		_, err = io.ReadFull(reader, buf)
		if err != nil {
			return nil, fmt.Errorf("read: %w", err)
		}

		args = append(args, string(buf[:size]))
	}

	return args, nil
}
