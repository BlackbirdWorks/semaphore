package redissegment_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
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
	"github.com/blackbirdworks/semaphore/testhelpers"
)

// ordinaryLatency is the time that each step of the link of the test takes (the dial, each reply, each write): a TLS
// link to another region, or a loaded host. It is a tenth of MinSocketTimeout: the rows at the bound connect, the
// rows below it do not.
const (
	respOK      = "+OK\r\n"
	kindNode    = "node"
	kindCluster = "cluster"
)

const ordinaryLatency = 100 * time.Millisecond

// slowLink is a connection to a healthy store on a link with a fixed latency. It never sleeps: a read or write under
// a deadline, when the configured timeout of that direction is shorter than the latency, fails as a timeout; one under
// a longer timeout (or with no deadline) goes through at once. The comparison uses the configured timeouts, not the
// time that is left until the deadline, so it does not move with the scheduling of the test.
type slowLink struct {
	net.Conn

	readTimeout, writeTimeout time.Duration

	readArmed, writeArmed atomic.Bool // a deadline is set
}

type stubPrimaries struct{}

func TestNewRequiresContextTimeoutOfAGoRedisClient(t *testing.T) {
	t.Parallel()

	const addr = "127.0.0.1:1" // never dialed: go-redis connects on the first command

	tests := []struct {
		client  func() redissegment.Client
		name    string
		wantErr bool
	}{
		{
			name:    "a node client without it",
			client:  func() redissegment.Client { return redis.NewClient(&redis.Options{Addr: addr}) },
			wantErr: true,
		},
		{
			name: "a node client with it",
			client: func() redissegment.Client {
				return redis.NewClient(&redis.Options{Addr: addr, ContextTimeoutEnabled: true})
			},
		},
		{
			name: "a cluster client without it",
			client: func() redissegment.Client {
				return redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{addr}})
			},
			wantErr: true,
		},
		{
			name: "a cluster client with it",
			client: func() redissegment.Client {
				return redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{addr}, ContextTimeoutEnabled: true})
			},
		},
		{
			name:   "a client whose timeouts are not reported",
			client: func() redissegment.Client { return &fakeStore{} },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := tt.client()

			prov, err := redissegment.New(
				client, &redissegment.Options{
					Deployment: redissegment.DeploymentStandalone,
					MissingKey: redissegment.MissingUnknown, Sockets: socketsOf(client),
					Primaries:  nil,
					Segments:   nil,
					Observer:   nil,
					Atomic:     nil,
					KeyPrefix:  "",
					MaxIDBytes: 0,
					Timeout:    0,
					Script:     false,
				},
			)

			if tt.wantErr {
				require.ErrorIs(t, err, redissegment.ErrContextTimeoutDisabled)
				require.ErrorIs(t, err, redissegment.ErrInvalidOptions)
				assert.Nil(t, prov)

				return
			}

			require.NoError(t, err)
			assert.NotNil(t, prov)
		})
	}
}

// resp is the RESP form of a command: what go-redis writes for it.
func resp(args ...string) string {
	var out strings.Builder

	fmt.Fprintf(&out, "*%d\r\n", len(args))

	for _, arg := range args {
		fmt.Fprintf(&out, "$%d\r\n%s\r\n", len(arg), arg)
	}

	return out.String()
}

// serveLoopbackConn refuses the HELLO of go-redis as an old store does, answers a first command when warm, reads the
// request, hands it to received and writes the reply.
func serveLoopbackConn(conn net.Conn, request, reply string, closeAfter, warm bool, received chan<- string) {
	defer func() { _ = conn.Close() }() // the client or the stop may have closed it first

	// go-redis opens with HELLO: refuse it as an old store does, and it goes on without
	hello := make([]byte, len(resp("hello", "2")))

	_, helloErr := io.ReadFull(conn, hello)
	if helloErr != nil {
		return
	}

	_, _ = io.WriteString(conn, "-ERR unknown command 'hello'\r\n")

	if warm { // a first command that the store answers, so the connection is set up and pooled
		ping := make([]byte, len(resp("ping")))

		_, pingErr := io.ReadFull(conn, ping)
		if pingErr != nil {
			return
		}

		_, _ = io.WriteString(conn, "+PONG\r\n")
	}

	buf := make([]byte, len(request))

	n, readErr := io.ReadFull(conn, buf)
	received <- string(buf[:n])

	if readErr != nil {
		return
	}

	_, _ = io.WriteString(conn, reply)

	if !closeAfter {
		_, _ = io.Copy(io.Discard, conn) // ends when the client closes the connection
	}
}

// loopback is a store on a loopback port that refuses the HELLO of go-redis, reads exactly the request that the test
// expects, hands the bytes it
// got to the test, and then writes the reply (nothing when it is empty) and closes the connection when closeAfter is
// set. It never answers a command by itself.
func loopback(t *testing.T, request, reply string, closeAfter, warm bool) (string, <-chan string) {
	t.Helper()

	lis, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, lis.Close()) })

	received := make(chan string, 4)

	go func() {
		for {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}

			go serveLoopbackConn(conn, request, reply, closeAfter, warm, received)
		}
	}()

	return lis.Addr().String(), received
}

// dialLoopback is a provider that owns a go-redis client for the loopback store: no identity commands, no retry
// and a socket read timeout of an hour, so only the deadline of the call can end a call that waits.
func dialLoopback(t *testing.T, addr string, timeout time.Duration) *redissegment.Provider {
	t.Helper()

	prov, err := redissegment.Dial(&redis.UniversalOptions{
		Addrs:           []string{addr},
		Protocol:        2,
		DisableIdentity: true,
		ReadTimeout:     time.Hour,
		MaxRetries:      -1,
	}, &redissegment.Options{
		Deployment: redissegment.DeploymentStandalone,
		MissingKey: redissegment.MissingUnknown, Atomic: new(false),
		Timeout: timeout,
		Segments: map[string]redissegment.SegmentOptions{
			segBeta: {},
			"f":     {Layout: redissegment.LayoutKeys, Key: flagPrefix},
		},
		Primaries:  nil,
		Sockets:    nil,
		Observer:   nil,
		KeyPrefix:  "",
		MaxIDBytes: 0,
		Script:     false,
	})
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, prov.Close()) })

	return prov
}

// A client that does not honour the deadline of the context keeps the call on the socket until its own read
// timeout. With ContextTimeoutEnabled the call ends at the timeout of the provider: the read timeout of this client
// is an hour, so only the deadline can end it. The connection is set up first by a command that the store answers
// (the dial and the handshake are done and the connection is pooled: pipelines have a pool of their own, of one),
// so the short deadline of the call covers the pipeline only. The store reads exactly the membership commands, and
// never answers them. The test waits under a failure bound, never for a measured time.
func TestAClientEndsACallAtItsDeadlineOnTheSocket(t *testing.T) {
	t.Parallel()

	request := resp("smismember", keyBeta, idAlice) + resp("exists", keyBeta)
	addr, received := loopback(t, request, "", false, true)
	client := redis.NewClient(&redis.Options{
		Addr:                  addr,
		Protocol:              2,
		DisableIdentity:       true,
		ContextTimeoutEnabled: true,
		ReadTimeout:           time.Hour,
		MaxRetries:            -1,
		PoolSize:              1,
		PipelinePoolSize:      1, // pipelines have a pool of their own: one connection, so the warm-up one is reused
	})

	t.Cleanup(func() { require.NoError(t, client.Close()) })

	warm := client.Pipeline()
	pong := warm.Do(boundedCtx(t), "ping")

	_, warmErr := warm.Exec(boundedCtx(t))

	require.NoError(t, warmErr, "the warm-up sets the connection up")
	require.Equal(t, "PONG", pong.Val())

	prov, err := redissegment.New(
		client,
		&redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			MissingKey: redissegment.MissingUnknown, Atomic: new(false),
			Timeout:    50 * time.Millisecond,
			Segments:   map[string]redissegment.SegmentOptions{segBeta: {}},
			Primaries:  nil,
			Sockets:    nil,
			Observer:   nil,
			KeyPrefix:  "",
			MaxIDBytes: 0,
			Script:     false,
		},
	)
	require.NoError(t, err)

	lookups := []segment.Lookup{lk(segBeta, idAlice)}
	done := make(chan error, 1)

	go func() { done <- prov.Contains(context.Background(), lookups) }()

	select {
	case err = <-done:
		require.ErrorIs(t, err, redissegment.ErrTimeout)
		assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))
	case <-boundedCtx(t).Done():
		require.FailNow(t, "the call did not end at its deadline")
	}

	select {
	case got := <-received:
		assert.Equal(t, request, got)
	case <-boundedCtx(t).Done():
		require.FailNow(t, "the store did not receive the membership commands")
	}
}

// TestRepliesOnTheWire runs the provider on a real go-redis client against stores that answer with the bytes of
// the test, and checks what a reply cut short or malformed is worth.
func TestRepliesOnTheWire(t *testing.T) {
	t.Parallel()

	bothKeys := resp("exists", flagPrefix+idAlice) + resp("exists", flagPrefix+"bob")
	setPipe := resp("smismember", keyBeta, idAlice, "zed") + resp("exists", keyBeta)

	tests := []struct {
		name       string
		request    string
		reply      string
		lookups    []segment.Lookup
		wantStates []segment.State
	}{
		{
			name:       "a malformed integer is not a negative answer",
			request:    resp("exists", flagPrefix+idAlice),
			reply:      ":invalid\r\n",
			lookups:    []segment.Lookup{lk("f", idAlice)},
			wantStates: []segment.State{segment.Unknown},
		},
		{
			name:       "a malformed integer after a valid reply: nothing of the batch is trusted",
			request:    bothKeys,
			reply:      ":1\r\n:invalid\r\n",
			lookups:    []segment.Lookup{lk("f", idAlice), lk("f", "bob")},
			wantStates: []segment.State{segment.Unknown, segment.Unknown},
		},
		{
			name:       "a valid reply and then the connection closes: the answer is kept",
			request:    bothKeys,
			reply:      ":1\r\n",
			lookups:    []segment.Lookup{lk("f", idAlice), lk("f", "bob")},
			wantStates: []segment.State{segment.Member, segment.Unknown},
		},
		{
			name:       "a truncated list is a transport failure",
			request:    setPipe,
			reply:      "*2\r\n:1\r\n",
			lookups:    []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed")},
			wantStates: []segment.State{segment.Unknown, segment.Unknown},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			addr, received := loopback(t, tt.request, tt.reply, true, false)
			prov := dialLoopback(t, addr, boundTimeout)

			err := prov.Contains(boundedCtx(t), tt.lookups)

			require.ErrorIs(t, err, redissegment.ErrUnavailable)
			require.NotErrorIs(t, err, redissegment.ErrProtocol)
			assert.Equal(t, tt.wantStates, states(tt.lookups))

			select {
			case got := <-received:
				assert.Equal(t, tt.request, got)
			case <-boundedCtx(t).Done():
				require.FailNow(t, "the store did not receive the request")
			}
		})
	}
}

func TestACompletedReplySurvivesALaterTransportError(t *testing.T) {
	t.Parallel()

	keys := map[string]bool{flagPrefix + idAlice: true}
	sets := failureSetBeta()

	runFailureCases(t, []failureCase{
		{
			name:        "keys layout: the connection closes after the first reply",
			store:       &fakeStore{keys: keys, exec: func(context.Context) error { return errDial }, completed: 1},
			lookups:     []segment.Lookup{lk("f", idAlice), lk("f", "bob")},
			wantStates:  []segment.State{segment.Member, segment.Unknown},
			wantClass:   redissegment.ClassUnavailable,
			wantSentry:  redissegment.ErrUnavailable,
			wantFailed:  1,
			wantPipes:   1,
			wantMessage: msgUnavailable1of2,
		},
		{
			name: "a client that leaves the completed replies unstamped: a transport error keeps them",
			store: &fakeStore{
				keys: keys, exec: func(context.Context) error { return errDial }, completed: 1, unstamped: true,
			},
			lookups:     []segment.Lookup{lk("f", idAlice), lk("f", "bob")},
			wantStates:  []segment.State{segment.Member, segment.Unknown},
			wantClass:   redissegment.ClassUnavailable,
			wantSentry:  redissegment.ErrUnavailable,
			wantFailed:  1,
			wantPipes:   1,
			wantMessage: msgUnavailable1of2,
		},
		{
			name: "a client that leaves the completed replies unstamped: a parse error trusts nothing",
			store: &fakeStore{
				keys: keys, completed: 1, unstamped: true,
				exec: func(context.Context) error {
					return errParse()
				},
			},
			lookups:     []segment.Lookup{lk("f", idAlice), lk("f", "bob")},
			wantStates:  []segment.State{segment.Unknown, segment.Unknown},
			wantClass:   redissegment.ClassUnavailable,
			wantSentry:  redissegment.ErrUnavailable,
			wantFailed:  2,
			wantPipes:   1,
			wantMessage: msgUnavailable2of2,
		},
		{
			name: "a pool timeout on one node keeps the replies of the others",
			store: &fakeStore{
				keys:      keys,
				exec:      func(context.Context) error { return redis.ErrPoolTimeout },
				completed: 1,
				unstamped: true,
			},
			lookups:     []segment.Lookup{lk("f", idAlice), lk("f", "bob")},
			wantStates:  []segment.State{segment.Member, segment.Unknown},
			wantClass:   redissegment.ClassUnavailable,
			wantSentry:  redissegment.ErrUnavailable,
			wantFailed:  1,
			wantPipes:   1,
			wantMessage: msgUnavailable1of2,
		},
		{
			name: "a server error first and a pool that is exhausted later: the healthy replies stay",
			store: &fakeStore{
				keys:      keys,
				exec:      func(context.Context) error { return serverError{msg: msgWrongType} },
				completed: 3,
				unstamped: true,
				reply: func(args []any) *fakeReply {
					switch args[1] {
					case flagPrefix + "zed":
						return &fakeReply{err: serverError{msg: msgWrongType}}
					case flagPrefix + "bob":
						return &fakeReply{err: redis.ErrPoolExhausted}
					}

					return nil
				},
			},
			lookups:     []segment.Lookup{lk("f", "zed"), lk("f", idAlice), lk("f", "bob")},
			wantStates:  []segment.State{segment.Unknown, segment.Member, segment.Unknown},
			wantClass:   redissegment.ClassUnavailable,
			wantSentry:  redissegment.ErrUnavailable,
			wantFailed:  2,
			wantPipes:   1,
			wantMessage: "redis segment: unavailable: 2 of 3 lookups failed",
		},
		{
			name: "a closed client on one node keeps the replies of the others",
			store: &fakeStore{
				keys: keys, exec: func(context.Context) error { return redis.ErrClosed }, completed: 1, unstamped: true,
			},
			lookups:     []segment.Lookup{lk("f", idAlice), lk("f", "bob")},
			wantStates:  []segment.State{segment.Member, segment.Unknown},
			wantClass:   redissegment.ClassUnavailable,
			wantSentry:  redissegment.ErrUnavailable,
			wantFailed:  1,
			wantPipes:   1,
			wantMessage: msgUnavailable1of2,
		},
		{
			name: "a transport error first and a parse error on a later command: nothing is trusted",
			store: &fakeStore{
				keys: keys, exec: func(context.Context) error { return errDial }, completed: 2, unstamped: true,
				reply: func(args []any) *fakeReply {
					if args[1] == flagPrefix+"bob" {
						return &fakeReply{err: errParse()}
					}

					return nil
				},
			},
			lookups:     []segment.Lookup{lk("f", idAlice), lk("f", "bob")},
			wantStates:  []segment.State{segment.Unknown, segment.Unknown},
			wantClass:   redissegment.ClassUnavailable,
			wantSentry:  redissegment.ErrUnavailable,
			wantFailed:  2,
			wantPipes:   1,
			wantMessage: msgUnavailable2of2,
		},
		{
			name:        "keys layout: it closes before any reply",
			store:       &fakeStore{keys: keys, exec: func(context.Context) error { return errDial }},
			lookups:     []segment.Lookup{lk("f", idAlice), lk("f", "bob")},
			wantStates:  []segment.State{segment.Unknown, segment.Unknown},
			wantClass:   redissegment.ClassUnavailable,
			wantSentry:  redissegment.ErrUnavailable,
			wantFailed:  2,
			wantPipes:   1,
			wantMessage: msgUnavailable2of2,
		},
		{
			name:        "set layout: the members answered, the key check did not",
			store:       &fakeStore{sets: sets, exec: func(context.Context) error { return errDial }, completed: 1},
			lookups:     []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed")},
			wantStates:  []segment.State{segment.Member, segment.Unknown},
			wantClass:   redissegment.ClassUnavailable,
			wantSentry:  redissegment.ErrUnavailable,
			wantFailed:  1,
			wantPipes:   1,
			wantMessage: msgUnavailable1of2,
		},
	})
}

func TestDialRefusesDisabledSocketDeadlines(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		opts redis.UniversalOptions
	}{
		{name: "read", opts: redis.UniversalOptions{Addrs: []string{"127.0.0.1:1"}, ReadTimeout: -2}},
		{name: "write", opts: redis.UniversalOptions{Addrs: []string{"127.0.0.1:1"}, WriteTimeout: -2}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			prov, err := redissegment.Dial(
				&tt.opts,
				&redissegment.Options{
					Deployment: redissegment.DeploymentStandalone,
					MissingKey: redissegment.MissingUnknown,
					Primaries:  nil,
					Sockets:    nil,
					Segments:   nil,
					Observer:   nil,
					Atomic:     nil,
					KeyPrefix:  "",
					MaxIDBytes: 0,
					Timeout:    0,
					Script:     false,
				},
			)

			require.ErrorIs(t, err, redissegment.ErrSocketDeadlineDisabled)
			require.ErrorIs(t, err, redissegment.ErrInvalidOptions)
			assert.Nil(t, prov)
		})
	}
}

func TestNewSocketTimeoutsOfBothClientKinds(t *testing.T) {
	t.Parallel()

	const addr = "127.0.0.1:1" // never dialed

	tests := []struct {
		name         string
		read, write  time.Duration
		wantNodeErr  bool
		wantClustErr bool
	}{
		{name: "both default", read: 0, write: 0},
		{name: "both positive", read: time.Second, write: time.Second},
		// go-redis reads a -1 as "default" for both kinds, and keeps the -2 of a cluster client as it is
		{name: "read -1", read: -1},
		{name: "write -1", read: time.Second, write: -1},
		{name: "read -2", read: -2, wantNodeErr: true, wantClustErr: true},
		{name: "write -2", read: time.Second, write: -2, wantNodeErr: true, wantClustErr: true},
		{name: "write follows a read of -2", read: -2, write: 0, wantNodeErr: true, wantClustErr: true},
	}

	for _, tt := range tests {
		for _, kind := range []string{"node", "cluster"} {
			t.Run(tt.name+" "+kind, func(t *testing.T) {
				t.Parallel()

				var client redissegment.Client

				wantErr := tt.wantNodeErr

				if kind == "node" {
					node := redis.NewClient(&redis.Options{
						Addr: addr, ContextTimeoutEnabled: true, ReadTimeout: tt.read, WriteTimeout: tt.write,
					})

					t.Cleanup(func() { require.NoError(t, node.Close()) })

					client = node
				} else {
					clust := redis.NewClusterClient(&redis.ClusterOptions{
						Addrs: []string{
							addr,
						},
						ContextTimeoutEnabled: true,
						ReadTimeout:           tt.read,
						WriteTimeout:          tt.write,
					})

					t.Cleanup(func() { require.NoError(t, clust.Close()) })

					client, wantErr = clust, tt.wantClustErr
				}

				_, err := redissegment.New(
					client, &redissegment.Options{
						Deployment: redissegment.DeploymentStandalone,
						MissingKey: redissegment.MissingUnknown, Sockets: socketsOf(client),
						Primaries:  nil,
						Segments:   nil,
						Observer:   nil,
						Atomic:     nil,
						KeyPrefix:  "",
						MaxIDBytes: 0,
						Timeout:    0,
						Script:     false,
					},
				)

				if wantErr {
					require.ErrorIs(t, err, redissegment.ErrSocketDeadlineDisabled)
					require.ErrorIs(t, err, redissegment.ErrInvalidOptions)

					return
				}

				require.NoError(t, err)
			})
		}
	}
}

// readCommand reads one RESP array of bulk strings.
func readCommand(reader *bufio.Reader) ([]string, error) {
	head, err := reader.ReadString('\n')
	if err != nil {
		return nil, fmt.Errorf("read string: %w", err)
	}

	count, err := strconv.Atoi(strings.TrimSpace(head[1:]))
	if err != nil {
		return nil, io.ErrUnexpectedEOF
	}

	args := make([]string, 0, count)

	for range count {
		line, lineErr := reader.ReadString('\n')
		if lineErr != nil {
			return nil, fmt.Errorf("read string: %w", lineErr)
		}

		size, sizeErr := strconv.Atoi(strings.TrimSpace(line[1:]))
		if sizeErr != nil {
			return nil, io.ErrUnexpectedEOF
		}

		buf := make([]byte, size+2)

		_, readErr := io.ReadFull(reader, buf)
		if readErr != nil {
			return nil, fmt.Errorf("read full: %w", readErr)
		}

		args = append(args, string(buf[:size]))
	}

	return args, nil
}

// TestAnExtraReplyIsAnErrorNotAPanic documents the difference with the valkey-go provider: a server that sends a
// reply that nobody asked for does not crash go-redis. The call that follows gets a clean connection and works.
func TestAnExtraReplyIsAnErrorNotAPanic(t *testing.T) {
	t.Parallel()

	lc := net.ListenConfig{}
	listener, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	var (
		conns sync.WaitGroup
		once  sync.Once
	)

	conns.Go(func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			conns.Go(func() {
				defer func() { assert.NoError(t, conn.Close()) }() // the client or the stop may have closed it first

				reader := bufio.NewReader(conn)

				for {
					args, cmdErr := readCommand(reader)
					if cmdErr != nil {
						return
					}

					reply := "+OK\r\n"

					switch strings.ToUpper(args[0]) {
					case "HELLO":
						reply = "-ERR unknown command\r\n"
					case "SMISMEMBER":
						reply = "*" + strconv.Itoa(len(args)-2) + "\r\n" + strings.Repeat(":1\r\n", len(args)-2)

						once.Do(func() { reply += ":1\r\n" }) // a reply that nobody asked for
					}

					_, err2 := conn.Write([]byte(reply))
					assert.NoError(t, err2)
				}
			})
		}
	})

	t.Cleanup(func() {
		require.NoError(t, listener.Close())

		conns.Wait()
	})

	prov, err := redissegment.Dial(&redis.UniversalOptions{Addrs: []string{listener.Addr().String()}, MaxRetries: -1},
		&redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			Timeout:    time.Second,
			MissingKey: redissegment.MissingNotMember,
			Segments:   map[string]redissegment.SegmentOptions{segBeta: {}},
			Primaries:  nil,
			Sockets:    nil,
			Observer:   nil,
			Atomic:     nil,
			KeyPrefix:  "",
			MaxIDBytes: 0,
			Script:     false,
		})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, prov.Close()) })

	first := []segment.Lookup{{Segment: segBeta, ID: "alice"}}
	require.NoError(t, prov.Contains(context.Background(), first))
	assert.Equal(t, []segment.State{segment.Member}, []segment.State{first[0].State})

	second := []segment.Lookup{{Segment: segBeta, ID: "alice"}}
	require.NoError(t, prov.Contains(context.Background(), second), "go-redis drops the dirty connection")
	assert.Equal(t, []segment.State{segment.Member}, []segment.State{second[0].State})
}

func (c *slowLink) SetReadDeadline(deadline time.Time) error {
	c.readArmed.Store(!deadline.IsZero())

	err := c.Conn.SetReadDeadline(deadline)
	if err != nil {
		return fmt.Errorf("set read deadline: %w", err)
	}

	return nil
}

func (c *slowLink) SetWriteDeadline(deadline time.Time) error {
	c.writeArmed.Store(!deadline.IsZero())

	err := c.Conn.SetWriteDeadline(deadline)
	if err != nil {
		return fmt.Errorf("set write deadline: %w", err)
	}

	return nil
}

func (c *slowLink) SetDeadline(deadline time.Time) error {
	c.readArmed.Store(!deadline.IsZero())
	c.writeArmed.Store(!deadline.IsZero())

	err := c.Conn.SetDeadline(deadline)
	if err != nil {
		return fmt.Errorf("set deadline: %w", err)
	}

	return nil
}

func (c *slowLink) Read(buf []byte) (int, error) {
	if c.readArmed.Load() && c.readTimeout < ordinaryLatency {
		return 0, os.ErrDeadlineExceeded
	}

	got, err := c.Conn.Read(buf)
	if errors.Is(err, io.EOF) {
		return got, io.EOF
	}

	if err != nil {
		return got, fmt.Errorf("read: %w", err)
	}

	return got, nil
}

func (c *slowLink) Write(buf []byte) (int, error) {
	if c.writeArmed.Load() && c.writeTimeout < ordinaryLatency {
		return 0, os.ErrDeadlineExceeded
	}

	got, err := c.Conn.Write(buf)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

// serveRESP answers the commands of a connection like a store that does not know HELLO (so go-redis falls back to
// RESP2): PING with PONG, everything else with OK. It returns when the connection ends.
func serveRESP(conn net.Conn) {
	defer func() { _ = conn.Close() }()

	reader := bufio.NewReader(conn)

	for {
		head, err := reader.ReadString('\n')
		if err != nil {
			return
		}

		count, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(head, "*")))
		if err != nil {
			return
		}

		args := make([]string, 0, count)

		for range count {
			size, readErr := reader.ReadString('\n')
			if readErr != nil {
				return
			}

			length, convErr := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(size, "$")))
			if convErr != nil {
				return
			}

			data := make([]byte, length+2)

			_, readErr = io.ReadFull(reader, data)
			if readErr != nil {
				return
			}

			args = append(args, string(data[:length]))
		}

		reply := respOK

		switch strings.ToUpper(args[0]) {
		case "HELLO":
			reply = "-ERR unknown command 'HELLO'\r\n"
		case "PING":
			reply = "+PONG\r\n"
		}

		_, err = conn.Write([]byte(reply))
		if err != nil {
			return
		}
	}
}

// startStore starts a store on a loopback port and returns its address.
func startStore(t *testing.T) string {
	t.Helper()

	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	var (
		wg    sync.WaitGroup
		mu    sync.Mutex
		conns []net.Conn
	)

	wg.Go(func() {
		for {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}

			mu.Lock()

			conns = append(conns, conn)
			mu.Unlock()

			wg.Go(func() { serveRESP(conn) })
		}
	})

	t.Cleanup(func() {
		require.NoError(t, lis.Close())

		mu.Lock()
		for _, conn := range conns {
			testhelpers.LogError(t, conn.Close())
		}
		mu.Unlock()

		wg.Wait()
	})

	return lis.Addr().String()
}

// go-redis runs the handshake that opens a connection (HELLO, then the init pipeline) under ReadTimeout and
// WriteTimeout, and the dial under DialTimeout (initConn in redis.go, dialConn in internal/pool/pool.go): a value
// below the time that a step of the link takes fails the first command against a healthy store. The rows at
// MinSocketTimeout must connect; the others are the control, they show that the link does delay the steps past the
// deadlines that go-redis sets, which is what MinSocketTimeout keeps out of reach of a configuration.
func TestClientHandshakeUnderSocketTimeouts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		options redis.Options
	}{
		{
			name: "all three at the lower bound",
			options: redis.Options{
				DialTimeout: redissegment.MinSocketTimeout, ReadTimeout: redissegment.MinSocketTimeout,
				WriteTimeout: redissegment.MinSocketTimeout,
			},
		},
		{
			name: "control: a read timeout below the bound",
			options: redis.Options{
				DialTimeout: redissegment.MinSocketTimeout, ReadTimeout: 10 * time.Millisecond,
				WriteTimeout: redissegment.MinSocketTimeout,
			},
			wantErr: os.ErrDeadlineExceeded,
		},
		{
			name: "control: a write timeout below the bound",
			options: redis.Options{
				DialTimeout: redissegment.MinSocketTimeout, ReadTimeout: redissegment.MinSocketTimeout,
				WriteTimeout: 10 * time.Millisecond,
			},
			wantErr: os.ErrDeadlineExceeded,
		},
		{
			name: "control: a dial timeout below the bound",
			options: redis.Options{
				DialTimeout: 10 * time.Millisecond, ReadTimeout: redissegment.MinSocketTimeout,
				WriteTimeout: redissegment.MinSocketTimeout,
			},
			wantErr: context.DeadlineExceeded,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			addr := startStore(t)

			opts := tt.options
			opts.Addr = addr
			opts.MaxRetries = -1
			opts.ContextTimeoutEnabled = true
			opts.Dialer = func(ctx context.Context, network, address string) (net.Conn, error) {
				// the dial takes ordinaryLatency: a configured dial timeout that is shorter ends it
				if _, ok := ctx.Deadline(); ok && opts.DialTimeout < ordinaryLatency {
					return nil, context.DeadlineExceeded
				}

				conn, err := (&net.Dialer{}).DialContext(ctx, network, address)
				if err != nil {
					return nil, fmt.Errorf("dial context: %w", err)
				}

				return &slowLink{Conn: conn, readTimeout: opts.ReadTimeout, writeTimeout: opts.WriteTimeout}, nil
			}

			client := redis.NewClient(&opts)

			t.Cleanup(func() { assert.NoError(t, client.Close()) })

			err := client.Ping(t.Context()).Err()

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
		})
	}
}

// New and Dial refuse a read, write or dial timeout that is positive and below MinSocketTimeout, for a node and for a
// cluster client, and name the setting. Unset (zero), -1 (the default) and the bound itself are accepted.
func TestNewSocketTimeoutBounds(t *testing.T) {
	t.Parallel()

	const addr = "127.0.0.1:1" // never dialed

	tests := []struct {
		name        string
		wantName    string
		read, write time.Duration
		dial        time.Duration
	}{
		{name: "all unset"},
		{
			name: "all at the lower bound", read: redissegment.MinSocketTimeout, write: redissegment.MinSocketTimeout,
			dial: redissegment.MinSocketTimeout,
		},
		{name: "read -1 is the default", read: -1},
		{name: "read just below", read: redissegment.MinSocketTimeout - 1, wantName: "ReadTimeout"},
		{name: "read far below", read: time.Millisecond, wantName: "ReadTimeout"},
		{name: "write just below", write: redissegment.MinSocketTimeout - 1, wantName: "WriteTimeout"},
		{name: "dial just below", dial: redissegment.MinSocketTimeout - 1, wantName: "DialTimeout"},
	}

	for _, tt := range tests {
		for _, kind := range []string{kindNode, kindCluster, "dial"} {
			t.Run(tt.name+" "+kind, func(t *testing.T) {
				t.Parallel()

				var err error

				switch kind {
				case kindNode:
					client := redis.NewClient(&redis.Options{
						Addr: addr, ContextTimeoutEnabled: true, ReadTimeout: tt.read, WriteTimeout: tt.write,
						DialTimeout: tt.dial,
					})

					t.Cleanup(func() { require.NoError(t, client.Close()) })

					_, err = redissegment.New(
						client, &redissegment.Options{
							Deployment: redissegment.DeploymentStandalone,
							MissingKey: redissegment.MissingUnknown, Sockets: socketsOf(client),
							Primaries:  nil,
							Segments:   nil,
							Observer:   nil,
							Atomic:     nil,
							KeyPrefix:  "",
							MaxIDBytes: 0,
							Timeout:    0,
							Script:     false,
						},
					)
				case kindCluster:
					client := redis.NewClusterClient(&redis.ClusterOptions{
						Addrs: []string{addr}, ContextTimeoutEnabled: true, ReadTimeout: tt.read,
						WriteTimeout: tt.write, DialTimeout: tt.dial,
					})

					t.Cleanup(func() { require.NoError(t, client.Close()) })

					_, err = redissegment.New(
						client, &redissegment.Options{
							Deployment: redissegment.DeploymentStandalone,
							MissingKey: redissegment.MissingUnknown, Sockets: socketsOf(client),
							Primaries:  nil,
							Segments:   nil,
							Observer:   nil,
							Atomic:     nil,
							KeyPrefix:  "",
							MaxIDBytes: 0,
							Timeout:    0,
							Script:     false,
						},
					)
				default:
					var prov *redissegment.Provider

					prov, err = redissegment.Dial(&redis.UniversalOptions{
						Addrs: []string{addr}, ReadTimeout: tt.read, WriteTimeout: tt.write, DialTimeout: tt.dial,
					},
						&redissegment.Options{Deployment: redissegment.DeploymentStandalone,
							MissingKey: redissegment.MissingUnknown,
							Primaries:  nil,
							Sockets:    nil,
							Segments:   nil,
							Observer:   nil,
							Atomic:     nil,
							KeyPrefix:  "",
							MaxIDBytes: 0,
							Timeout:    0,
							Script:     false})
					if prov != nil {
						t.Cleanup(func() { assert.NoError(t, prov.Close()) })
					}
				}

				if tt.wantName == "" {
					require.NoError(t, err)

					return
				}

				require.ErrorIs(t, err, redissegment.ErrSocketTimeoutTooShort)
				require.ErrorIs(t, err, redissegment.ErrInvalidOptions)
				assert.Contains(t, err.Error(), tt.wantName)
			})
		}
	}
}

// TestUniversal_Describe: the deployment, the finder of the primary and the timeouts that Describe takes from each
// kind of client that NewUniversal makes from the settings, by the same choice as redis.NewUniversalClient.
func TestUniversal_Describe(t *testing.T) {
	t.Parallel()

	const addr = "127.0.0.1:1" // never dialed: go-redis connects on the first command

	timeouts := redis.UniversalOptions{
		ContextTimeoutEnabled: true, ReadTimeout: time.Second, WriteTimeout: 2 * time.Second,
		DialTimeout: 3 * time.Second,
	}

	tests := []struct {
		opts           func(*redis.UniversalOptions)
		name           string
		wantDeployment redissegment.Deployment
		wantPrimaries  bool
	}{
		{
			name: "one address is standalone",
			opts: func(o *redis.UniversalOptions) { o.Addrs = []string{addr} },

			wantDeployment: redissegment.DeploymentStandalone,
		},
		{
			name: "a master name is sentinel",
			opts: func(o *redis.UniversalOptions) {
				o.Addrs, o.MasterName = []string{addr}, "primary"
			},
			wantDeployment: redissegment.DeploymentSentinel,
		},
		{
			name:           "several addresses are a cluster",
			opts:           func(o *redis.UniversalOptions) { o.Addrs = []string{addr, "127.0.0.1:2"} },
			wantDeployment: redissegment.DeploymentCluster,
			wantPrimaries:  true,
		},
		{
			name:           "the cluster mode with one address is a cluster",
			opts:           func(o *redis.UniversalOptions) { o.Addrs, o.IsClusterMode = []string{addr}, true },
			wantDeployment: redissegment.DeploymentCluster,
			wantPrimaries:  true,
		},
		{
			name: "sentinels in the cluster mode are a cluster",
			opts: func(o *redis.UniversalOptions) {
				o.Addrs, o.MasterName, o.RouteRandomly = []string{addr}, "primary", true
			},
			wantDeployment: redissegment.DeploymentCluster,
			wantPrimaries:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			settings := timeouts
			tt.opts(&settings)

			client := redissegment.NewUniversal(&settings)

			t.Cleanup(func() { require.NoError(t, client.Close()) })

			var opts redissegment.Options

			client.Describe(&opts)

			assert.Equal(t, tt.wantDeployment, opts.Deployment)
			assert.Equal(t, tt.wantPrimaries, opts.Primaries != nil)
			assert.Equal(t, tt.wantPrimaries, client.Cluster() != nil)
			require.NotNil(t, opts.Sockets)
			assert.Equal(t, redissegment.SocketTimeouts{
				ContextTimeoutEnabled: true, Read: time.Second, Write: 2 * time.Second, Dial: 3 * time.Second,
			}, *opts.Sockets)
		})
	}
}

// TestNewUniversal_SameKindAsGoRedis: for each combination of settings that decides the kind, the client of
// NewUniversal is of the same go-redis type as the client of redis.NewUniversalClient.
func TestNewUniversal_SameKindAsGoRedis(t *testing.T) {
	t.Parallel()

	const (
		first  = "127.0.0.1:1" // never dialed: go-redis connects on the first command
		second = "127.0.0.1:2"
	)

	tests := []struct {
		opts *redis.UniversalOptions
		name string
	}{
		{name: "no address", opts: &redis.UniversalOptions{}},
		{name: "one address", opts: &redis.UniversalOptions{Addrs: []string{first}}},
		{name: "two addresses", opts: &redis.UniversalOptions{Addrs: []string{first, second}}},
		{name: "cluster mode, one address", opts: &redis.UniversalOptions{Addrs: []string{first}, IsClusterMode: true}},
		{name: "cluster mode, no address", opts: &redis.UniversalOptions{IsClusterMode: true}},
		{name: "master name", opts: &redis.UniversalOptions{Addrs: []string{first}, MasterName: "m"}},
		{
			name: "master name, two addresses",
			opts: &redis.UniversalOptions{Addrs: []string{first, second}, MasterName: "m"},
		},
		{
			name: "master name, cluster mode",
			opts: &redis.UniversalOptions{Addrs: []string{first}, MasterName: "m", IsClusterMode: true},
		},
		{
			name: "master name, route by latency",
			opts: &redis.UniversalOptions{Addrs: []string{first}, MasterName: "m", RouteByLatency: true},
		},
		{
			name: "master name, route randomly",
			opts: &redis.UniversalOptions{Addrs: []string{first}, MasterName: "m", RouteRandomly: true},
		},
		{
			name: "route randomly, no master name",
			opts: &redis.UniversalOptions{Addrs: []string{first}, RouteRandomly: true},
		},
		{
			name: "route by latency, two addresses",
			opts: &redis.UniversalOptions{Addrs: []string{first, second}, RouteByLatency: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			wantOpts, gotOpts := *tt.opts, *tt.opts
			want := redis.NewUniversalClient(&wantOpts)
			got := redissegment.NewUniversal(&gotOpts)

			t.Cleanup(func() { require.NoError(t, want.Close()); _ = got.Close() })

			assert.Equal(t, fmt.Sprintf("%T", want), fmt.Sprintf("%T", got.UniversalClient))
			// the settings of a cluster client are the ones go-redis builds for it
			assert.Equal(t, strings.Contains(fmt.Sprintf("%T", want), "ClusterClient"), got.Cluster() != nil)
		})
	}
}

// TestNewDeploymentAndPrimariesAgree: a provider for a cluster needs the finder of the primary, and a finder of the
// primary means a cluster. A half-stated cluster is refused and not run as one server.
func TestNewDeploymentAndPrimariesAgree(t *testing.T) {
	t.Parallel()

	const addr = "127.0.0.1:1"

	tests := []struct {
		settings *redis.UniversalOptions
		mutate   func(*redissegment.Options)
		name     string
	}{
		{
			name:     "cluster deployment without primaries",
			settings: &redis.UniversalOptions{Addrs: []string{addr, addr}},
			mutate:   func(o *redissegment.Options) { o.Primaries = nil },
		},
		{
			name:     "primaries without the cluster deployment",
			settings: &redis.UniversalOptions{Addrs: []string{addr, addr}},
			mutate:   func(o *redissegment.Options) { o.Deployment = redissegment.DeploymentStandalone },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.settings.ContextTimeoutEnabled = true
			client := redissegment.NewUniversal(tt.settings)

			t.Cleanup(func() { require.NoError(t, client.Close()) })

			var opts redissegment.Options

			client.Describe(&opts)
			tt.mutate(&opts)

			_, err := redissegment.New(client, &opts)
			require.ErrorIs(t, err, redissegment.ErrInvalidOptions)
		})
	}
}

// TestNewDeploymentMustBeStated: New cannot tell a cluster client from a node client, so a zero Deployment is refused
// and each stated one is accepted.
func TestNewDeploymentMustBeStated(t *testing.T) {
	t.Parallel()

	const addr = "127.0.0.1:1"

	tests := []struct {
		name    string
		opts    redissegment.Options
		wantErr bool
	}{
		{
			name: "unstated",
			opts: redissegment.Options{
				Primaries:  nil,
				Sockets:    nil,
				Segments:   nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MissingKey: "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
				Deployment: 0,
			},
			wantErr: true,
		},
		{
			name: "standalone",
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				Primaries:  nil,
				Sockets:    nil,
				Segments:   nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MissingKey: "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
		},
		{
			name: "sentinel",
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentSentinel,
				Primaries:  nil,
				Sockets:    nil,
				Segments:   nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MissingKey: "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
		},
		{
			name: "cluster",
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentCluster,
				Primaries:  stubPrimaries{},
				Sockets:    nil,
				Segments:   nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MissingKey: "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := redis.NewClient(&redis.Options{Addr: addr, ContextTimeoutEnabled: true})

			t.Cleanup(func() { require.NoError(t, client.Close()) })

			prov, err := redissegment.New(client, &tt.opts)
			if tt.wantErr {
				require.ErrorIs(t, err, redissegment.ErrInvalidOptions)
				assert.Nil(t, prov)

				return
			}

			require.NoError(t, err)
			require.NoError(t, prov.Shutdown(t.Context()))
		})
	}
}

func (stubPrimaries) MasterForKey(context.Context, string) (*redis.Client, error) {
	return nil, context.Canceled
}
