package redissegment_test

import (
	"bufio"
	"context"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
)

const (
	atomicKey    = "seg:{late}"
	segLate      = "late"
	replyOne     = ":1\r\n"
	atomicTimout = 5 * time.Second
	cmdMulti     = "multi"
	cmdExec      = "exec"
	lateMember   = "alice"
	lateStranger = "zed"
)

// respServer is a loopback store that speaks enough RESP for the provider: SMISMEMBER and EXISTS over its sets,
// MULTI and EXEC, and the refusal of HELLO. between runs when a data command has been served, or queued in a
// transaction (before EXEC runs it): a test creates a set there, between the two commands of a lookup.
type respServer struct {
	ln      net.Listener
	sets    map[string]map[string]bool
	counts  map[string]int
	between func()
	wg      sync.WaitGroup
	mu      sync.Mutex
}

func newRespServer(t *testing.T) *respServer {
	t.Helper()

	lis, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	srv := &respServer{ln: lis, sets: map[string]map[string]bool{}, counts: map[string]int{}}

	srv.wg.Go(srv.accept)

	t.Cleanup(func() {
		_ = lis.Close()

		srv.wg.Wait()
	})

	return srv
}

func (s *respServer) accept() {
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}

		s.wg.Go(func() {
			defer conn.Close()

			s.serve(conn)
		})
	}
}

// createOnFirstCommand makes the server create the set {alice} when the first data command has been served or
// queued, once.
func (s *respServer) createOnFirstCommand(key string, members ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.between = func() {
		s.between = nil

		s.sets[key] = map[string]bool{}
		for _, id := range members {
			s.sets[key][id] = true
		}
	}
}

func (s *respServer) count(name string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.counts[name]
}

func (s *respServer) serve(conn net.Conn) {
	reader, writer := bufio.NewReader(conn), bufio.NewWriter(conn)
	queued := make([][]string, 0, 2)
	inTx := false

	for {
		args, err := readCommand(reader)
		if err != nil {
			return
		}

		name := strings.ToLower(args[0])

		s.mu.Lock()
		s.counts[name]++
		s.mu.Unlock()

		var reply string

		switch {
		case name == cmdMulti:
			inTx, queued, reply = true, queued[:0], "+OK\r\n"
		case name == cmdExec:
			reply = s.execReply(queued)
			inTx, queued = false, queued[:0]
		case inTx:
			queued = append(queued, args)
			reply = "+QUEUED\r\n"

			s.fire()
		default:
			reply = s.dataReply(args)

			if name != "hello" {
				s.fire()
			}
		}

		_, _ = writer.WriteString(reply)

		if reader.Buffered() == 0 && writer.Flush() != nil {
			return
		}
	}
}

// fire runs the hook of the test, once.
func (s *respServer) fire() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.between != nil {
		s.between()
	}
}

func (s *respServer) execReply(queued [][]string) string {
	var out strings.Builder

	out.WriteString("*" + strconv.Itoa(len(queued)) + "\r\n")

	for _, args := range queued {
		out.WriteString(s.dataReply(args))
	}

	return out.String()
}

func (s *respServer) dataReply(args []string) string {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch strings.ToLower(args[0]) {
	case "hello":
		return "-ERR unknown command 'hello'\r\n"
	case "exists":
		if _, ok := s.sets[args[1]]; ok {
			return replyOne
		}

		return ":0\r\n"
	case "smismember":
		var out strings.Builder

		out.WriteString("*" + strconv.Itoa(len(args)-2) + "\r\n")

		for _, id := range args[2:] {
			if s.sets[args[1]][id] {
				out.WriteString(replyOne)
			} else {
				out.WriteString(":0\r\n")
			}
		}

		return out.String()
	}

	return "-ERR unknown command\r\n"
}

func dialRespServer(t *testing.T, srv *respServer, opts *redissegment.Options) *redissegment.Provider {
	t.Helper()

	opts.Timeout = atomicTimout
	opts.Segments = map[string]redissegment.SegmentOptions{segLate: {Key: atomicKey}}

	prov, err := redissegment.Dial(&redis.UniversalOptions{
		Addrs:           []string{srv.ln.Addr().String()},
		Protocol:        2,
		DisableIdentity: true,
		MaxRetries:      -1,
	}, opts)
	require.NoError(t, err)

	t.Cleanup(func() { _ = prov.Close() })

	return prov
}

// TestAtomicExistenceOnTheWire creates the set between the two commands of a lookup: after the first command of the
// lookup has been served, or while the commands are queued in the transaction. The default answers from one state of
// the set, the plain pair shows the gap that the check closes.
func TestAtomicExistenceOnTheWire(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		wantStates     []segment.State
		opts           redissegment.Options
		wantMulti      int
		wantExists     int
		wantSMIsMember int
		create         bool
		seeded         bool
		wantAtomic     bool
	}{
		{
			name: "default: a set created between the commands is seen whole", create: true, wantAtomic: true,
			opts:       redissegment.Options{MissingKey: redissegment.MissingUnknown},
			wantStates: []segment.State{segment.Member, segment.NotMember},
			wantMulti:  1, wantExists: 1, wantSMIsMember: 1,
		},
		{
			name: "atomic true: the same", create: true, wantAtomic: true,
			opts:       redissegment.Options{MissingKey: redissegment.MissingUnknown, Atomic: new(true)},
			wantStates: []segment.State{segment.Member, segment.NotMember},
			wantMulti:  1, wantExists: 1, wantSMIsMember: 1,
		},
		{
			name: "default: a set that does not exist is unknown", wantAtomic: true,
			opts:       redissegment.Options{MissingKey: redissegment.MissingUnknown},
			wantStates: []segment.State{segment.Unknown, segment.Unknown},
			wantMulti:  1, wantExists: 1, wantSMIsMember: 1,
		},
		{
			name: "default: a set that exists is answered", wantAtomic: true, seeded: true,
			opts:       redissegment.Options{MissingKey: redissegment.MissingUnknown},
			wantStates: []segment.State{segment.Member, segment.NotMember},
			wantMulti:  1, wantExists: 1, wantSMIsMember: 1,
		},
		{
			name: "atomic false: a set created between the commands is a wrong non-member", create: true,
			opts:       redissegment.Options{MissingKey: redissegment.MissingUnknown, Atomic: new(false)},
			wantStates: []segment.State{segment.NotMember, segment.NotMember},
			wantExists: 1, wantSMIsMember: 1,
		},
		{
			name: "missingKey notMember sends no existence check", create: true,
			opts:           redissegment.Options{MissingKey: redissegment.MissingNotMember},
			wantStates:     []segment.State{segment.NotMember, segment.NotMember},
			wantSMIsMember: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newRespServer(t)

			if tt.seeded {
				srv.sets[atomicKey] = map[string]bool{lateMember: true}
			}

			if tt.create {
				srv.createOnFirstCommand(atomicKey, lateMember)
			}

			prov := dialRespServer(t, srv, &tt.opts)
			lookups := []segment.Lookup{
				{Segment: segLate, ID: lateMember},
				{Segment: segLate, ID: lateStranger},
			}

			require.NoError(t, prov.Contains(context.Background(), lookups))
			assert.Equal(t, tt.wantStates, []segment.State{lookups[0].State, lookups[1].State})
			assert.Equal(t, tt.wantMulti, srv.count(cmdMulti), "MULTI")
			assert.Equal(t, tt.wantMulti, srv.count(cmdExec), "EXEC")
			assert.Equal(t, tt.wantExists, srv.count("exists"), "EXISTS")
			assert.Equal(t, tt.wantSMIsMember, srv.count("smismember"), "SMISMEMBER")
			assert.Equal(t, tt.wantAtomic, prov.AtomicExistence())
			assert.Equal(t, tt.wantAtomic, segment.HasAtomicExistence(prov))
		})
	}
}
