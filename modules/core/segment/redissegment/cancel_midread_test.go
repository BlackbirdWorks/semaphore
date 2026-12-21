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

// reactionBound ends the wait of the stub for a client that neither closes its connection nor sends on it; the client
// itself gives up after its read timeout, so the bound is never reached by a client that behaves.
const reactionBound = 5 * time.Second

// clientPatience is every timeout of the client and of the provider, and the context of the lookups that no mode cuts.
// It is far beyond what a healthy exchange takes, so that a starved runner cannot end a whole reply (the cut lookups
// end by their own event).
const clientPatience = time.Minute

const (
	midReadPrefix  = "mid:"
	midReadSegment = "people"
)

const (
	outcomeAnswered = iota
	outcomeUnknown
	outcomeWrong
)

// midReadStub is a store that answers every EXISTS in two parts: the first byte of the integer reply, then the rest
// once an event has happened. The id of a lookup says which: "c" the stub cancels the context of the caller (the rest
// follows when the cancel has returned), "d" the deadline of the call ends and the client reacts (it drops the
// connection, or it sends its next command on it: the rest follows then), "n" no event, the reply is whole.
type midReadStub struct {
	// lost is the error of the first whole reply that did not answer.
	lost    atomic.Value
	cancels map[string]context.CancelFunc
	address string
	// halves counts the replies that were cut in two, by the mode of the lookup (the index of mode, see modeOf).
	halves   [3]atomic.Int64
	accepted atomic.Int64
	mu       sync.Mutex
}

// midReadMember is the data of the stub: whether the key of the member exists, a pure function of the key.
func midReadMember(key string) bool {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))

	return h.Sum32()%2 == 0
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
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()
		}
		mu.Unlock()

		wg.Wait()
	})

	return stub
}

func (s *midReadStub) serve(conn net.Conn) {
	// a connection that the client dropped ends here, so the stub holds no descriptor for it
	//nolint:errcheck // best-effort cleanup in defer
	defer func() { _ = conn.Close() }()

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
			s.exists(conn, reader, words[1])

			continue
		default:
			reply = "-ERR unsupported\r\n"
		}

		_, err = io.WriteString(conn, reply)
		if err != nil {
			return
		}
	}
}

func (s *midReadStub) exists(conn net.Conn, reader *bufio.Reader, key string) {
	reply := ":0\r\n"
	if midReadMember(key) {
		reply = ":" + "1\r\n"
	}

	id := strings.TrimPrefix(key, midReadPrefix)

	switch id[strings.LastIndexByte(id, ':')+1:] {
	case "n":
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = io.WriteString(conn, reply)
	case "c":
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = io.WriteString(conn, reply[:1])

		s.halves[0].Add(1)

		s.cancel(id)

		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = io.WriteString(conn, reply[1:])
	default:
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = io.WriteString(conn, reply[:1])

		s.halves[1].Add(1)

		// the client reacts to its deadline: the connection ends (the read fails) or the next command arrives on it
		// (a client that reused a connection with a reply half read); only a stuck client reaches the bound
		//idioms:allow wallclock: socket deadline uses Go runtime poller clock
		//nolint:errcheck // best-effort socket deadline update
		_ = conn.SetReadDeadline(time.Now().Add(reactionBound))
		//nolint:errcheck // test checks connection state after peek/read
		_, _ = reader.Peek(1)
		//nolint:errcheck // best-effort socket deadline update
		_ = conn.SetReadDeadline(time.Time{})

		//nolint:errcheck // best-effort write in test handler or fake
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

		_, readErr = io.ReadFull(reader, word)
		if readErr != nil {
			return nil, fmt.Errorf("word: %w", readErr)
		}

		words = append(words, string(word[:size]))
	}

	return words, nil
}

// A lookup that is cancelled, or that reaches its deadline, while its reply is being read must not leave the unread
// rest of the reply on a connection that another lookup then reads: go-redis drops such a connection. 20,000 lookups
// with distinct answers per key (a third cancelled in the middle of the reply, a third ended by their deadline in the
// middle of it, a third whole), 16 at a time on a pool of 4: no lookup answers wrongly, the pool never holds more
// connections than its size, and it still answers afterwards.
func TestProvider_CancelledMidReplyNeverAnswersAnotherCaller(t *testing.T) {
	t.Parallel()

	const (
		lookupsTotal = 20000
		workers      = 16
		poolSize     = 4
	)

	stub := newMidReadStub(t)
	client := redis.NewClient(&redis.Options{
		Addr: stub.address, PoolSize: poolSize, PipelinePoolSize: poolSize, ContextTimeoutEnabled: true,
		Protocol: 2, DialTimeout: clientPatience, ReadTimeout: clientPatience, WriteTimeout: clientPatience,
		PoolTimeout: clientPatience,
	})

	t.Cleanup(func() { assert.NoError(t, client.Close()) })

	provider, err := redissegment.New(client, &redissegment.Options{
		Deployment: redissegment.DeploymentStandalone,
		Timeout:    clientPatience,
		Segments: map[string]redissegment.SegmentOptions{
			midReadSegment: {Layout: redissegment.LayoutKeys, Key: midReadPrefix},
		},
	})
	require.NoError(t, err)

	var (
		outcomes       [3][3]atomic.Int64 // by mode (number % 3), then outcome
		maxConns, next atomic.Int64
		wg             sync.WaitGroup
	)

	for range workers {
		wg.Go(func() {
			for {
				number := next.Add(1)
				if number > lookupsTotal {
					return
				}

				outcomes[number%3][stub.lookupOnce(provider, number)].Add(1)
				raiseTo(&maxConns, openConns(client))
			}
		})
	}

	wg.Wait()

	// the pool still serves plain lookups, one after the other and together
	for k := range 8 {
		id := fmt.Sprintf("after-%d:n", k)
		after := []segment.Lookup{{Segment: midReadSegment, ID: id}}

		require.NoError(t, provider.Contains(t.Context(), after))
		assert.Equal(t, memberState(midReadMember(midReadPrefix+id)), after[0].State)
	}

	// the whole replies all answered right, the cut ones never answered wrong and some were cut in the reply
	whole := &outcomes[2]

	assert.EqualValues(
		t, (lookupsTotal+1)/3, whole[outcomeAnswered].Load(), "every whole reply answered right (first loss: %v)",
		stub.lost.Load(),
	)

	for mode := range outcomes {
		assert.Zero(t, outcomes[mode][outcomeWrong].Load(), "lookups of mode %d answered with another answer", mode)
	}

	// a cancel without a deadline does not end the socket read (go-redis reads under the deadline of the context), so
	// those lookups read their whole reply and answer; a deadline in the reply ends the read: Unknown, connection dropped
	for mode := range 2 {
		assert.Positive(t, stub.halves[mode].Load(), "replies of mode %d were cut in the middle", mode)
	}

	assert.Positive(
		t,
		outcomes[1][outcomeUnknown].Load(),
		"lookups that reached their deadline in the reply were Unknown",
	)
	assert.Positive(t, outcomes[0][outcomeAnswered].Load(), "cancelled lookups still read a whole reply")

	assert.LessOrEqual(t, maxConns.Load(), int64(2*poolSize), "each of the two pools holds at most its size")
	t.Log("connections accepted", stub.accepted.Load(), "most held at once", maxConns.Load())
}

// openConns is the connections the client holds now: the main pool and the pool of the pipelines (the provider sends
// its lookups in pipelines, which use the second one and spill into the first).
func openConns(client *redis.Client) int64 {
	stats := client.PoolStats()
	total := int64(stats.TotalConns)

	if stats.PipelineStats != nil {
		total += int64(stats.PipelineStats.TotalConns)
	}

	return total
}

// raiseTo lifts the maximum to value unless another worker lifted it higher.
func raiseTo(maximum *atomic.Int64, value int64) {
	for {
		current := maximum.Load()
		if value <= current || maximum.CompareAndSwap(current, value) {
			return
		}
	}
}

// lookupOnce runs the lookup of one id under the context its mode asks for and says how it ended: answered right,
// Unknown, or answered with a state that is not the one of its key.
func (s *midReadStub) lookupOnce(provider *redissegment.Provider, number int64) int {
	mode := [...]string{"c", "d", "n"}[number%3]
	id := fmt.Sprintf("%d:%s", number, mode)

	ctx, cancel := context.WithTimeout(context.Background(), clientPatience)
	defer cancel()

	switch mode {
	case "d":
		cancel()

		ctx, cancel = context.WithTimeout(context.Background(), 5*time.Millisecond)
		defer cancel()
	case "c":
		s.remember(id, cancel)
		defer s.forget(id)
	}

	lookups := []segment.Lookup{{Segment: midReadSegment, ID: id}}
	err := provider.Contains(ctx, lookups)

	switch {
	case lookups[0].State == segment.Unknown:
		if mode == "n" && err != nil {
			s.lost.CompareAndSwap(nil, err.Error())
		}

		return outcomeUnknown
	case lookups[0].State != memberState(midReadMember(midReadPrefix+id)) || err != nil:
		return outcomeWrong
	}

	return outcomeAnswered
}

func memberState(member bool) segment.State {
	if member {
		return segment.Member
	}

	return segment.NotMember
}
