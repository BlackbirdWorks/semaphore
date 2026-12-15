package redissegment_test

import (
	"bufio"
	"context"
	"fmt"
	"hash/fnv"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
)

const midReadPrefix = "mid:"

// midReadMember is the data of the stub: whether the key of the member exists, a pure function of the key.
func midReadMember(key string) bool {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))

	return h.Sum32()%2 == 0
}

// midReadStub is a store that answers every EXISTS in two parts: the first byte of the integer reply, then a pause, then
// the rest. The id of a lookup says what happens in the pause: "c" the caller cancels its context, "d" nothing (the
// deadline of the call ends in the pause), "n" no pause.
type midReadStub struct {
	mu       sync.Mutex
	cancels  map[string]context.CancelFunc
	accepted atomic.Int64
	address  string
}

func newMidReadStub(tb testing.TB) *midReadStub {
	tb.Helper()

	var lc net.ListenConfig

	listener, err := lc.Listen(tb.Context(), "tcp", "127.0.0.1:0")
	require.NoError(tb, err)

	stub := &midReadStub{address: listener.Addr().String(), cancels: map[string]context.CancelFunc{}}

	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		conns []net.Conn
	)

	wg.Go(func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			stub.accepted.Add(1)
			mu.Lock()

			conns = append(conns, conn)

			mu.Unlock()
			wg.Go(func() { stub.serve(conn) })
		}
	})

	tb.Cleanup(func() {
		assert.NoError(tb, listener.Close())

		mu.Lock()
		for _, conn := range conns {
			_ = conn.Close()
		}
		mu.Unlock()

		wg.Wait()
	})

	return stub
}

func (s *midReadStub) serve(conn net.Conn) {
	reader := bufio.NewReader(conn)

	for {
		words, err := readWords(reader)
		if err != nil {
			return
		}

		var reply string

		switch strings.ToUpper(words[0]) {
		case "PING":
			reply = "+PONG\r\n"
		case "EXISTS":
			s.exists(conn, words[1])

			continue
		default:
			reply = "-ERR unsupported\r\n"
		}

		if _, err = io.WriteString(conn, reply); err != nil {
			return
		}
	}
}

func (s *midReadStub) exists(conn net.Conn, key string) {
	reply := ":0\r\n"
	if midReadMember(key) {
		reply = ":1\r\n"
	}

	id := strings.TrimPrefix(key, midReadPrefix)

	switch id[strings.LastIndexByte(id, ':')+1:] {
	case "n":
		_, _ = io.WriteString(conn, reply)
	case "c":
		_, _ = io.WriteString(conn, reply[:1])

		s.cancel(id)

		time.Sleep(2 * time.Millisecond)

		_, _ = io.WriteString(conn, reply[1:])
	default:
		_, _ = io.WriteString(conn, reply[:1])

		time.Sleep(30 * time.Millisecond)

		_, _ = io.WriteString(conn, reply[1:])
	}
}

func (s *midReadStub) remember(id string, cancel context.CancelFunc) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.cancels[id] = cancel
}

func (s *midReadStub) forget(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	delete(s.cancels, id)
}

func (s *midReadStub) cancel(id string) {
	s.mu.Lock()
	cancel := s.cancels[id]
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
}

func readWords(reader *bufio.Reader) ([]string, error) {
	header, err := reader.ReadString('\n')
	if err != nil {
		return nil, fmt.Errorf("read: %w", err)
	}

	count, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(header, "*")))
	if err != nil {
		return nil, fmt.Errorf("count: %w", err)
	}

	words := make([]string, 0, count)

	for range count {
		sizeLine, readErr := reader.ReadString('\n')
		if readErr != nil {
			return nil, fmt.Errorf("size: %w", readErr)
		}

		size, convErr := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(sizeLine, "$")))
		if convErr != nil {
			return nil, fmt.Errorf("size: %w", convErr)
		}

		word := make([]byte, size+2)
		if _, readErr = io.ReadFull(reader, word); readErr != nil {
			return nil, fmt.Errorf("word: %w", readErr)
		}

		words = append(words, string(word[:size]))
	}

	return words, nil
}

// A lookup that is cancelled, or that reaches its deadline, while its reply is being read must not leave the unread rest
// of the reply on a connection that another lookup then reads: go-redis drops such a connection. 20,000 lookups with
// distinct answers per key (a third cancelled in the middle of the reply, a third ended by their deadline in the middle
// of it, a third whole), 16 at a time on a pool of 4: no lookup answers wrongly, the pool never holds more connections
// than its size, and it still answers afterwards.
func TestProvider_CancelledMidReplyNeverAnswersAnotherCaller(t *testing.T) {
	t.Parallel()

	const (
		lookupsTotal = 20000
		workers      = 16
		poolSize     = 4
	)

	stub := newMidReadStub(t)
	client := redis.NewClient(&redis.Options{
		Addr: stub.address, PoolSize: poolSize, ContextTimeoutEnabled: true, Protocol: 2,
		DialTimeout: time.Second, ReadTimeout: time.Second, WriteTimeout: time.Second,
	})

	t.Cleanup(func() { assert.NoError(t, client.Close()) })

	provider, err := redissegment.New(client, &redissegment.Options{
		Segments: map[string]redissegment.SegmentOptions{
			"people": {Layout: redissegment.LayoutKeys, Key: midReadPrefix},
		},
	})
	require.NoError(t, err)

	var (
		wrong, answered, failed, maxConns atomic.Int64
		next                              atomic.Int64
		wg                                sync.WaitGroup
	)

	for range workers {
		wg.Go(func() {
			for {
				n := next.Add(1)
				if n > lookupsTotal {
					return
				}

				mode := [...]string{"c", "d", "n"}[n%3]
				id := fmt.Sprintf("%d:%s", n, mode)
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)

				if mode == "d" {
					cancel()

					ctx, cancel = context.WithTimeout(context.Background(), 5*time.Millisecond)
				}

				if mode == "c" {
					stub.remember(id, cancel)
				}

				lookups := []segment.Lookup{{Segment: "people", ID: id}}
				callErr := provider.Contains(ctx, lookups)

				cancel()
				stub.forget(id)
				maxConns.Store(max(maxConns.Load(), int64(client.PoolStats().TotalConns)))

				want := memberState(midReadMember(midReadPrefix + id))

				switch {
				case lookups[0].State == segment.Unknown:
					failed.Add(1)
				case lookups[0].State != want || callErr != nil:
					wrong.Add(1)
				default:
					answered.Add(1)
				}
			}
		})
	}

	wg.Wait()

	// the pool still serves a plain lookup
	after := []segment.Lookup{{Segment: "people", ID: "after:n"}}
	require.NoError(t, provider.Contains(t.Context(), after))
	assert.Equal(t, memberState(midReadMember(midReadPrefix+"after:n")), after[0].State)

	assert.Zero(t, wrong.Load(), "lookups that answered with the answer of another one")
	assert.EqualValues(t, lookupsTotal, wrong.Load()+answered.Load()+failed.Load())
	assert.Positive(t, answered.Load(), "the whole replies answered")
	assert.Positive(t, failed.Load(), "the interrupted lookups were Unknown")
	assert.LessOrEqual(t, maxConns.Load(), int64(poolSize), "the pool never grows past its size")
	assert.Positive(t, client.PoolStats().TotalConns, "the pool does not shrink to nothing")
	t.Log("answered", answered.Load(), "unknown", failed.Load(), "wrong", wrong.Load(),
		"connections accepted", stub.accepted.Load(), "pool", client.PoolStats().TotalConns)
}

func memberState(member bool) segment.State {
	if member {
		return segment.Member
	}

	return segment.NotMember
}
