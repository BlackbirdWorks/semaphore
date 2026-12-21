package redissegment_test

import (
	"bufio"
	"context"
	"errors"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
)

const (
	keyAud       = "audience:{a}"
	keyRes       = "restricted:{s}"
	smisAud      = "smismember audience:{a} init-probe"
	smisRes      = "smismember restricted:{s} init-probe"
	atomicKey    = "seg:{late}"
	segLate      = "late"
	replyOne     = ":1\r\n"
	atomicTimout = 5 * time.Second
	cmdMulti     = "multi"
	cmdExec      = "exec"
	lateMember   = "alice"
	lateStranger = "zed"
)

const (
	modeScript     = "script"
	existsGhostKey = "exists semaphore:segment:{ghost}"
)

var errClientPanic = errors.New("client panic")

var errNoPrimaries = errors.New("no primaries in this test")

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

// noPrimaries is the finder of a cluster whose primaries are never asked: these rows read no snapshot.
type noPrimaries struct{}

func newRespServer(t *testing.T) *respServer {
	t.Helper()

	lis, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	srv := &respServer{ln: lis, sets: map[string]map[string]bool{}, counts: map[string]int{}}

	srv.wg.Go(srv.accept)

	t.Cleanup(func() {
		require.NoError(t, lis.Close())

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
			defer func() { _ = conn.Close() }() // Stop may have closed it first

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

	_, _ = out.WriteString("*" + strconv.Itoa(len(queued)) + "\r\n")

	for _, args := range queued {
		_, _ = out.WriteString(s.dataReply(args))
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

		_, _ = out.WriteString("*" + strconv.Itoa(len(args)-2) + "\r\n")

		for _, id := range args[2:] {
			if s.sets[args[1]][id] {
				_, _ = out.WriteString(replyOne)
			} else {
				_, _ = out.WriteString(":0\r\n")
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

	t.Cleanup(func() { require.NoError(t, prov.Close()) })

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
			name:       "default: a set created between the commands is seen whole",
			create:     true,
			wantAtomic: true,
			opts: redissegment.Options{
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
			wantStates:     []segment.State{segment.Member, segment.NotMember},
			wantMulti:      1,
			wantExists:     1,
			wantSMIsMember: 1,
		},
		{
			name:       "atomic true: the same",
			create:     true,
			wantAtomic: true,
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Atomic:     new(true),
				Primaries:  nil,
				Sockets:    nil,
				Segments:   nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantStates:     []segment.State{segment.Member, segment.NotMember},
			wantMulti:      1,
			wantExists:     1,
			wantSMIsMember: 1,
		},
		{
			name:       "default: a set that does not exist is unknown",
			wantAtomic: true,
			opts: redissegment.Options{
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
			wantStates:     []segment.State{segment.Unknown, segment.Unknown},
			wantMulti:      1,
			wantExists:     1,
			wantSMIsMember: 1,
		},
		{
			name:       "default: a set that exists is answered",
			wantAtomic: true,
			seeded:     true,
			opts: redissegment.Options{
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
			wantStates:     []segment.State{segment.Member, segment.NotMember},
			wantMulti:      1,
			wantExists:     1,
			wantSMIsMember: 1,
		},
		{
			name:   "atomic false: a set created between the commands is a wrong non-member",
			create: true,
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Atomic:     new(false),
				Primaries:  nil,
				Sockets:    nil,
				Segments:   nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantStates:     []segment.State{segment.NotMember, segment.NotMember},
			wantExists:     1,
			wantSMIsMember: 1,
		},
		{
			name:   "missingKey notMember sends no existence check",
			create: true,
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingNotMember,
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

func atomicData() *fakeStore {
	return &fakeStore{
		sets: map[string]map[string]bool{
			keyBeta:    {idAlice: true},
			keyChurned: {carolID: true},
		},
		keys: map[string]bool{keyFlagAlice: true},
	}
}

func TestProviderAtomicExistence(t *testing.T) {
	t.Parallel()

	unknown := redissegment.MissingUnknown

	tests := []struct {
		client     func(store *fakeStore) redissegment.Client
		name       string
		opts       redissegment.Options
		wantAtomic bool
	}{
		{
			name: "missingKey unknown, default",
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: unknown,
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
			wantAtomic: true,
		},
		{
			name: "atomic true",
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: unknown,
				Atomic:     new(true),
				Primaries:  nil,
				Sockets:    nil,
				Segments:   nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantAtomic: true,
		},
		{
			name: "atomic false",
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: unknown,
				Atomic:     new(false),
				Primaries:  nil,
				Sockets:    nil,
				Segments:   nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
		},
		{
			name: modeScript,
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: unknown,
				Script:     true,
				Primaries:  nil,
				Sockets:    nil,
				Segments:   nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
			},
			wantAtomic: true,
		},
		{
			name: "script with atomic false", opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: unknown, Atomic: new(false), Script: true,
				Primaries:  nil,
				Sockets:    nil,
				Segments:   nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
			},
		},
		{
			name: "missingKey notMember has no existence check",
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingNotMember,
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
		},
		{
			name: "missingKey unset is notMember",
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
			name: "script with missingKey notMember sends no existence check",
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingNotMember,
				Script:     true,
				Primaries:  nil,
				Sockets:    nil,
				Segments:   nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
			},
		},
		{
			name: "one segment that says unknown is enough",
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				Segments: map[string]redissegment.SegmentOptions{
					"a": {MissingKey: redissegment.MissingNotMember}, "b": {MissingKey: unknown},
				},
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MissingKey: "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantAtomic: true,
		},
		{
			name: "no segment says unknown",
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: unknown, Segments: map[string]redissegment.SegmentOptions{
					"a": {MissingKey: redissegment.MissingNotMember}, "b": {Layout: redissegment.LayoutKeys},
				},
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var client redissegment.Client = atomicData()
			if tt.client != nil {
				client = tt.client(atomicData())
			}

			if tt.opts.Segments == nil {
				tt.opts.Segments = map[string]redissegment.SegmentOptions{"a": {}}
			}

			prov, err := redissegment.New(client, &tt.opts)
			require.NoError(t, err)

			assert.Equal(t, tt.wantAtomic, prov.AtomicExistence())
			assert.Equal(t, tt.wantAtomic, segment.HasAtomicExistence(prov))
		})
	}
}

func TestContainsAtomicCheck(t *testing.T) {
	t.Parallel()

	unknown := redissegment.MissingUnknown
	alice := []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, carolID), lk(segGhost, idAlice)}

	tests := []struct {
		store         *fakeStore
		wrap          func(store *fakeStore) redissegment.Client
		name          string
		lookups       []segment.Lookup
		wantStates    []segment.State
		wantPipelines [][]string
		opts          redissegment.Options
		wantTx        int
	}{
		{
			name:  "default: one transaction for the whole call",
			store: atomicData(),
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: unknown,
				Segments:   twoSegments(),
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			lookups:    []segment.Lookup{lk(segBeta, idAlice), lk(segChurned, carolID), lk(segBeta, carolID)},
			wantStates: []segment.State{segment.Member, segment.Member, segment.NotMember},
			wantPipelines: [][]string{{
				"smismember " + keyBeta + " alice carol", "exists " + keyBeta,
				"smismember " + keyChurned + " carol", "exists " + keyChurned,
			}},
			wantTx: 1,
		},
		{
			name: "a sentinel deployment is one transaction for the whole call", store: atomicData(),
			opts: redissegment.Options{
				MissingKey: unknown, Segments: twoSegments(), Deployment: redissegment.DeploymentSentinel,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			lookups:    []segment.Lookup{lk(segBeta, idAlice), lk(segChurned, carolID), lk(segBeta, carolID)},
			wantStates: []segment.State{segment.Member, segment.Member, segment.NotMember},
			wantPipelines: [][]string{{
				"smismember " + keyBeta + " alice carol", "exists " + keyBeta,
				"smismember " + keyChurned + " carol", "exists " + keyChurned,
			}},
			wantTx: 1,
		},
		{
			name:  "atomic false: no transaction",
			store: atomicData(),
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: unknown,
				Atomic:     new(false),
				Segments:   twoSegments(),
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			lookups:    []segment.Lookup{lk(segBeta, idAlice)},
			wantStates: []segment.State{segment.Member},
			wantPipelines: [][]string{{
				"smismember " + keyBeta + " alice", "exists " + keyBeta,
			}},
		},
		{
			name:  "a set that is missing is unknown",
			store: atomicData(),
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: unknown,
				Segments:   map[string]redissegment.SegmentOptions{segGhost: {}},
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			lookups:    alice[2:],
			wantStates: []segment.State{segment.Unknown},
			wantPipelines: [][]string{{
				"smismember semaphore:segment:{ghost} alice", existsGhostKey,
			}},
			wantTx: 1,
		},
		{
			name:  "missingKey notMember sends no transaction",
			store: atomicData(),
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingNotMember,
				Segments:   twoSegments(),
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			lookups:    []segment.Lookup{lk(segBeta, idAlice)},
			wantStates: []segment.State{segment.Member},
			wantPipelines: [][]string{{
				"smismember " + keyBeta + " alice",
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var client redissegment.Client = tt.store
			if tt.wrap != nil {
				client = tt.wrap(tt.store)
			}

			prov, err := redissegment.New(client, &tt.opts)
			require.NoError(t, err)

			require.NoError(t, prov.Contains(context.Background(), tt.lookups))
			assert.Equal(t, tt.wantStates, states(tt.lookups))
			assert.Equal(t, tt.wantPipelines, tt.store.commands())
			assert.Equal(t, tt.wantTx, tt.store.txCount(), "transactions")
		})
	}
}

// TestContainsAtomicCheckOnACluster: a transaction is one key on a cluster (go-redis refuses one that spans slots), so
// each set segment is a transaction of its own, and the lookups of the keys layout stay in the plain pipeline.
func TestContainsAtomicCheckOnACluster(t *testing.T) {
	t.Parallel()

	segs := map[string]redissegment.SegmentOptions{
		segBeta: {}, segChurned: {}, "flags": {Layout: redissegment.LayoutKeys, Key: flagPrefix},
	}

	tests := []struct {
		store         *fakeStore
		name          string
		lookups       []segment.Lookup
		wantStates    []segment.State
		wantPipelines [][]string
		opts          redissegment.Options
		wantTx        int
	}{
		{
			name:  "default: a transaction for each set, the keys in the plain pipeline",
			store: atomicData(),
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Segments:   segs,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			lookups: []segment.Lookup{lk(segBeta, idAlice), lk(segChurned, carolID), lk("flags", idAlice)},
			wantStates: []segment.State{
				segment.Member, segment.Member, segment.Member,
			},
			wantPipelines: [][]string{
				{"exists " + keyFlagAlice},
				{"smismember " + keyBeta + " alice", "exists " + keyBeta},
				{"smismember " + keyChurned + " carol", "exists " + keyChurned},
			},
			wantTx: 2,
		},
		{
			name: "atomic false: one pipeline", store: atomicData(),
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown, Atomic: new(false), Segments: segs,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			lookups:    []segment.Lookup{lk(segBeta, idAlice), lk("flags", idAlice)},
			wantStates: []segment.State{segment.Member, segment.Member},
			wantPipelines: [][]string{{
				"smismember " + keyBeta + " alice", "exists " + keyBeta, "exists " + keyFlagAlice,
			}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tt.opts.Deployment, tt.opts.Primaries = redissegment.DeploymentCluster, noPrimaries{}

			prov, err := redissegment.New(tt.store, &tt.opts)
			require.NoError(t, err)

			require.NoError(t, prov.Contains(context.Background(), tt.lookups))
			assert.Equal(t, tt.wantStates, states(tt.lookups))
			assert.ElementsMatch(t, tt.wantPipelines, tt.store.commands())
			assert.Equal(t, tt.wantTx, tt.store.txCount(), "transactions")
		})
	}
}

func TestContainsAtomicCheckFailures(t *testing.T) {
	t.Parallel()

	segs := map[string]redissegment.SegmentOptions{segBeta: {}, segChurned: {}}
	errBoom := errClientPanic

	tests := []struct {
		wantSentry error
		store      *fakeStore
		name       string
		wantStates []segment.State
		wantClass  redissegment.Class
		cluster    bool
	}{
		{
			name: "a store that refuses MULTI fails the lookups of the call", store: &fakeStore{
				sets: map[string]map[string]bool{keyBeta: {idAlice: true}}, noTx: true,
			},
			wantSentry: redissegment.ErrServer, wantClass: redissegment.ClassServer,
			wantStates: []segment.State{segment.Unknown, segment.Unknown},
		},
		{
			name: "a store that refuses MULTI on a cluster fails the lookups of the call", store: &fakeStore{
				sets: map[string]map[string]bool{keyBeta: {idAlice: true}}, noTx: true,
			},
			cluster:    true,
			wantSentry: redissegment.ErrServer, wantClass: redissegment.ClassServer,
			wantStates: []segment.State{segment.Unknown, segment.Unknown},
		},
		{
			name: "a panic of a transaction on a cluster is every lookup unknown", store: &fakeStore{
				sets: map[string]map[string]bool{keyBeta: {idAlice: true}},
				exec: func(context.Context) error { panic(errBoom) },
			},
			cluster:    true,
			wantSentry: redissegment.ErrUnavailable, wantClass: redissegment.ClassUnavailable,
			wantStates: []segment.State{segment.Unknown, segment.Unknown},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			deployment, primaries := redissegment.DeploymentStandalone, redissegment.PrimaryFinder(nil)
			if tt.cluster {
				deployment, primaries = redissegment.DeploymentCluster, noPrimaries{}
			}

			prov, err := redissegment.New(
				tt.store, &redissegment.Options{
					MissingKey: redissegment.MissingUnknown, Segments: segs,
					Deployment: deployment, Primaries: primaries,
					Sockets:    nil,
					Observer:   nil,
					Atomic:     nil,
					KeyPrefix:  "",
					MaxIDBytes: 0,
					Timeout:    0,
					Script:     false,
				},
			)
			require.NoError(t, err)

			lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segChurned, carolID)}

			err = prov.Contains(context.Background(), lookups)

			require.ErrorIs(t, err, tt.wantSentry)
			assert.Equal(t, tt.wantStates, states(lookups))
			assert.Equal(t, tt.wantClass, prov.Status().LastFailure)
		})
	}
}

func TestInitProbesTheTransaction(t *testing.T) {
	t.Parallel()

	tests := []struct {
		store         *fakeStore
		name          string
		wantMsg       string
		wantPipelines [][]string
		opts          redissegment.Options
		wantTx        int
	}{
		{
			name:  "the default probes MULTI and EXEC on the key of each namespace",
			store: &fakeStore{},
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Segments:   twoSegments(),
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantPipelines: [][]string{
				{cmdPing, "smismember " + keyBeta + " init-probe", "exists " + keyBeta},
				{"smismember " + keyBeta + " init-probe", "exists " + keyBeta},
			},
			wantTx: 1,
		},
		{
			name:  "segments that differ in the missing key: the check is probed for the sets that say unknown",
			store: &fakeStore{},
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				Segments: map[string]redissegment.SegmentOptions{
					"a": {Key: keyAud, MissingKey: redissegment.MissingNotMember},
					"s": {Key: keyRes, MissingKey: redissegment.MissingUnknown},
				},
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MissingKey: "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantPipelines: [][]string{
				{
					cmdPing, smisAud, smisRes,
					"exists " + keyRes,
				},
				{smisRes, "exists " + keyRes},
			},
			wantTx: 1,
		},
		{
			name:  "segments that differ in the missing key: the script is probed for the sets that say unknown",
			store: &fakeStore{},
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				Script:     true,
				Segments: map[string]redissegment.SegmentOptions{
					"a": {Key: keyAud, MissingKey: redissegment.MissingNotMember},
					"s": {Key: keyRes, MissingKey: redissegment.MissingUnknown},
				},
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MissingKey: "",
				MaxIDBytes: 0,
				Timeout:    0,
			},
			wantPipelines: [][]string{
				{
					cmdPing, smisAud,
					"eval_ro " + redissegment.Script + " 1 " + keyRes + " init-probe",
					"evalsha_ro " + redissegment.ScriptSHA + " 1 " + keyRes + " init-probe",
				},
			},
		},
		{
			name:  "the script probe of a key that a segment reads without checking it adds the plain probe",
			store: &fakeStore{},
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				Script:     true,
				Segments: map[string]redissegment.SegmentOptions{
					"a": {Key: keyAud, MissingKey: redissegment.MissingNotMember},
					"b": {Key: keyAud, MissingKey: redissegment.MissingUnknown},
				},
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MissingKey: "",
				MaxIDBytes: 0,
				Timeout:    0,
			},
			wantPipelines: [][]string{
				{
					cmdPing, smisAud, "eval_ro " + redissegment.Script + " 1 " + keyAud + " init-probe",
					"evalsha_ro " + redissegment.ScriptSHA + " 1 " + keyAud + " init-probe",
				},
			},
		},
		{
			name: "atomic false probes no transaction", store: &fakeStore{},
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown, Atomic: new(false), Segments: twoSegments(),
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantPipelines: [][]string{{cmdPing, "smismember " + keyBeta + " init-probe", "exists " + keyBeta}},
		},
		{
			name:  "a store that refuses MULTI fails Init and names the command",
			store: &fakeStore{noTx: true},
			opts: redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Segments:   twoSegments(),
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantMsg: msgInit + "the command MULTI/EXEC is not available: " +
				msgServer,
			wantPipelines: [][]string{
				{cmdPing, "smismember " + keyBeta + " init-probe", "exists " + keyBeta},
				{"smismember " + keyBeta + " init-probe", "exists " + keyBeta},
			},
			wantTx: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			prov, err := redissegment.New(tt.store, &tt.opts)
			require.NoError(t, err)

			err = prov.Init(context.Background())

			if tt.wantMsg != "" {
				require.ErrorIs(t, err, redissegment.ErrServer)
				assert.Equal(t, tt.wantMsg, err.Error())
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantPipelines, tt.store.commands())
			assert.Equal(t, tt.wantTx, tt.store.txCount(), "transactions")
		})
	}
}

// The provider states the behaviour of its store: it starts, stops, reports on and checks the existence of it.
func TestProvider_CapabilitiesStateTheLifecycle(t *testing.T) {
	t.Parallel()

	prov, err := redissegment.New(
		atomicData(),
		&redissegment.Options{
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
	)
	require.NoError(t, err)

	caps := prov.Capabilities()

	assert.Same(t, prov, caps.Initializer)
	assert.Same(t, prov, caps.Shutdowner)
	assert.Same(t, prov, caps.Existencer)
	assert.Same(t, prov, caps.Health)
	assert.Same(t, prov, caps.Atomic)
	assert.Nil(t, caps.Stale)
	assert.False(t, caps.AnswersFromMemory)
}

func TestAtomicUsesOneScriptForEachSet(t *testing.T) {
	t.Parallel()

	script := "eval " + redissegment.Script + " 1 "
	bySHA := "evalsha " + redissegment.ScriptSHA + " 1 "

	tests := []struct {
		opts         *redissegment.Options
		name         string
		lookups      []segment.Lookup
		wantCommands [][]string
		wantStates   []segment.State
	}{
		{
			name: "atomic is one script that checks the key and the ids (loaded by the first call)",
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Script:     true,
				Segments:   twoSegments(),
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
			},
			lookups:      []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed")},
			wantCommands: [][]string{{bySHA + keyBeta + " alice zed"}, {script + keyBeta + " alice zed"}},
			wantStates:   []segment.State{segment.Member, segment.NotMember},
		},
		{
			name: "a script for each set in the same pipeline",
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Script:     true,
				Segments:   twoSegments(),
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
			},
			lookups: []segment.Lookup{lk(segBeta, idAlice), lk(segChurned, idAlice), lk(segBeta, "zed")},
			wantCommands: [][]string{
				{bySHA + keyBeta + " alice zed", bySHA + keyChurned + " alice"},
				{script + keyBeta + " alice zed", script + keyChurned + " alice"},
			},
			wantStates: []segment.State{segment.Member, segment.Unknown, segment.NotMember},
		},
		{
			name: "without atomic it is two commands",
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Segments:   twoSegments(),
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			lookups:      []segment.Lookup{lk(segBeta, idAlice)},
			wantCommands: [][]string{{cmdBeta + " alice", existsBeta}},
			wantStates:   []segment.State{segment.Member},
		},
		{
			name: "atomic without a key check has nothing to protect",
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				Script:     true, MissingKey: redissegment.MissingNotMember, Segments: twoSegments(),
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
			},
			lookups:      []segment.Lookup{lk(segBeta, idAlice)},
			wantCommands: [][]string{{cmdBeta + " alice"}},
			wantStates:   []segment.State{segment.Member},
		},
		{
			name: "atomic with only a keys segment has nothing to protect",
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Script:     true,
				Segments: map[string]redissegment.SegmentOptions{
					"f": {Layout: redissegment.LayoutKeys, Key: flagPrefix},
				},
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
			},
			lookups:      []segment.Lookup{lk("f", idAlice)},
			wantCommands: [][]string{{cmdExistsFlagAlice}},
			wantStates:   []segment.State{segment.Member},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &fakeStore{
				sets: map[string]map[string]bool{keyBeta: {idAlice: true}},
				keys: map[string]bool{keyFlagAlice: true},
			}
			prov := newProvider(t, store, tt.opts)

			require.NoError(t, prov.Contains(context.Background(), tt.lookups))
			assert.Equal(t, tt.wantStates, states(tt.lookups))
			assert.Equal(t, tt.wantCommands, store.commands())
		})
	}
}

func TestAtomicScriptReplies(t *testing.T) {
	t.Parallel()

	tests := []struct {
		reply      any
		wantErr    error
		name       string
		wantStates []segment.State
	}{
		{
			name:       "key missing",
			reply:      []any{int64(0), int64(0), int64(0)},
			wantStates: []segment.State{segment.Unknown, segment.Unknown},
		},
		{
			name:       "key there",
			reply:      []any{int64(1), int64(1), int64(0)},
			wantStates: []segment.State{segment.Member, segment.NotMember},
		},
		{
			name:       "a member of a key that the check says is missing is still a member",
			reply:      []any{int64(0), int64(1), int64(0)},
			wantStates: []segment.State{segment.Member, segment.Unknown},
		},
		{
			name:       "too few replies",
			reply:      []any{int64(1), int64(1)},
			wantStates: []segment.State{segment.Unknown, segment.Unknown},
			wantErr:    redissegment.ErrProtocol,
		},
		{
			name:       "a reply that is not 0 or 1",
			reply:      []any{int64(1), int64(5), int64(0)},
			wantStates: []segment.State{segment.Unknown, segment.Unknown},
			wantErr:    redissegment.ErrProtocol,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &fakeStore{reply: func([]any) *fakeReply { return &fakeReply{value: tt.reply} }}
			prov := newProvider(
				t,
				store,
				&redissegment.Options{
					Deployment: redissegment.DeploymentStandalone,
					MissingKey: redissegment.MissingUnknown,
					Script:     true,
					Segments:   twoSegments(),
					Primaries:  nil,
					Sockets:    nil,
					Observer:   nil,
					Atomic:     nil,
					KeyPrefix:  "",
					MaxIDBytes: 0,
					Timeout:    0,
				},
			)
			lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed")}

			err := prov.Contains(context.Background(), lookups)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantStates, states(lookups))
		})
	}
}

func TestInitStatusAndShutdown(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr    error
		store      *fakeStore
		name       string
		wantStatus redissegment.Status
	}{
		{
			name:       "the store answers",
			store:      &fakeStore{},
			wantStatus: redissegment.Status{Ready: true},
		},
		{
			name:       nameStoreDown,
			store:      &fakeStore{exec: func(context.Context) error { return errDial }},
			wantErr:    redissegment.ErrUnavailable,
			wantStatus: redissegment.Status{LastFailure: redissegment.ClassUnavailable},
		},
		{
			name: "the reply is not a pong",
			store: &fakeStore{reply: func([]any) *fakeReply {
				return &fakeReply{}
			}},
			wantErr:    redissegment.ErrProtocol,
			wantStatus: redissegment.Status{LastFailure: redissegment.ClassProtocol},
		},
		{
			name: "the reply is another string than PONG",
			store: &fakeStore{reply: func([]any) *fakeReply {
				return &fakeReply{value: "OK"}
			}},
			wantErr:    redissegment.ErrProtocol,
			wantStatus: redissegment.Status{LastFailure: redissegment.ClassProtocol},
		},
		{
			name: "the reply is an error of the store",
			store: &fakeStore{reply: func([]any) *fakeReply {
				return &fakeReply{err: serverError{msg: "ERR the store cannot answer"}}
			}},
			wantErr:    redissegment.ErrServer,
			wantStatus: redissegment.Status{LastFailure: redissegment.ClassServer},
		},
		{
			name: "PING refused by the ACL and nothing else to probe: the store is not refused for it",
			store: &fakeStore{reply: func([]any) *fakeReply {
				return &fakeReply{err: serverError{msg: "NOPERM"}}
			}},
			wantStatus: redissegment.Status{Ready: true},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			prov := newProvider(
				t,
				tt.store,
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

			err := prov.Init(context.Background())

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.ErrorIs(t, err, redissegment.ErrInit)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantStatus, prov.Status())

			require.NoError(t, prov.Shutdown(boundedCtx(t)))

			closed := tt.wantStatus
			closed.Closed = true
			assert.Equal(t, closed, prov.Status())
		})
	}
}

func TestStatusFollowsTheCalls(t *testing.T) {
	t.Parallel()

	down := false
	store := &fakeStore{
		sets: map[string]map[string]bool{keyBeta: {idAlice: true}},
		exec: func(context.Context) error {
			if down {
				return errDial
			}

			return nil
		},
	}
	prov := newProvider(
		t,
		store,
		&redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			MissingKey: redissegment.MissingUnknown,
			Segments:   twoSegments(),
			Primaries:  nil,
			Sockets:    nil,
			Observer:   nil,
			Atomic:     nil,
			KeyPrefix:  "",
			MaxIDBytes: 0,
			Timeout:    0,
			Script:     false,
		},
	)

	require.NoError(t, prov.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}))
	assert.Equal(t, redissegment.Status{Ready: true}, prov.Status())

	down = true

	require.Error(t, prov.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}))
	assert.Equal(t, redissegment.Status{Ready: true, LastFailure: redissegment.ClassUnavailable}, prov.Status())
}

func TestExists(t *testing.T) {
	t.Parallel()

	segs := map[string]redissegment.SegmentOptions{
		segBeta: {}, segGone: {}, "f": {Layout: redissegment.LayoutKeys, Key: flagPrefix},
	}

	tests := []struct {
		name       string
		store      *fakeStore
		names      []string
		wantStates []segment.State
		wantErr    error
		wantCmds   [][]string
	}{
		{
			name:       "loaded and not loaded sets in one pipeline",
			store:      &fakeStore{sets: map[string]map[string]bool{keyBeta: {idAlice: true}}},
			names:      []string{segBeta, segGone},
			wantStates: []segment.State{segment.Member, segment.NotMember},
			wantCmds:   [][]string{{existsBeta, "exists semaphore:segment:{gone}"}},
		},
		{
			name:       "keys layout and unconfigured segments cannot tell",
			store:      &fakeStore{},
			names:      []string{"f", segOther},
			wantStates: []segment.State{segment.Unknown, segment.Unknown},
			wantCmds:   [][]string{},
		},
		{
			name:       "no names",
			store:      &fakeStore{},
			names:      []string{},
			wantStates: []segment.State{},
			wantCmds:   [][]string{},
		},
		{
			name:       nameStoreDown,
			store:      &fakeStore{exec: func(context.Context) error { return errDial }},
			names:      []string{segBeta},
			wantStates: []segment.State{segment.Unknown},
			wantErr:    redissegment.ErrUnavailable,
			wantCmds:   [][]string{{existsBeta}},
		},
		{
			name: "a reply that is not an integer",
			store: &fakeStore{reply: func([]any) *fakeReply {
				return &fakeReply{value: "x"}
			}},
			names:      []string{segBeta},
			wantStates: []segment.State{segment.Unknown},
			wantErr:    redissegment.ErrProtocol,
			wantCmds:   [][]string{{existsBeta}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			prov := newProvider(
				t,
				tt.store,
				&redissegment.Options{
					Deployment: redissegment.DeploymentStandalone,
					MissingKey: redissegment.MissingUnknown,
					Segments:   segs,
					Primaries:  nil,
					Sockets:    nil,
					Observer:   nil,
					Atomic:     nil,
					KeyPrefix:  "",
					MaxIDBytes: 0,
					Timeout:    0,
					Script:     false,
				},
			)

			got, err := prov.Exists(context.Background(), tt.names)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantStates, got)
			assert.Equal(t, tt.wantCmds, tt.store.commands())
		})
	}
}

func TestDocumentedDefaults(t *testing.T) {
	t.Parallel()

	assert.Equal(t, 100*time.Millisecond, redissegment.DefaultTimeout)
	assert.Equal(t, "semaphore:segment:", redissegment.DefaultKeyPrefix)

	tests := []struct {
		name        string
		timeout     time.Duration
		wantTimeout time.Duration
	}{
		{name: "the default timeout", wantTimeout: redissegment.DefaultTimeout},
		{name: "a configured timeout", timeout: 3 * time.Second, wantTimeout: 3 * time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// inside the bubble the clock is fake and starts at a fixed time, so the deadline is exact
			synctest.Test(t, func(t *testing.T) {
				var deadline time.Time

				start := time.Now()
				store := &fakeStore{exec: func(ctx context.Context) error {
					deadline, _ = ctx.Deadline()

					return nil
				}}
				prov := newProvider(t, store, &redissegment.Options{
					Deployment: redissegment.DeploymentStandalone,
					MissingKey: redissegment.MissingUnknown,
					Timeout:    tt.timeout,
					Segments:   map[string]redissegment.SegmentOptions{"ghost": {}},
					Primaries:  nil,
					Sockets:    nil,
					Observer:   nil,
					Atomic:     nil,
					KeyPrefix:  "",
					MaxIDBytes: 0,
					Script:     false,
				})
				lookups := []segment.Lookup{lk("ghost", idAlice)}

				require.NoError(t, prov.Contains(context.Background(), lookups))

				assert.Equal(t, start.Add(tt.wantTimeout), deadline)
				assert.Equal(t, []segment.State{segment.Unknown}, states(lookups), "a missing key is unknown")
				assert.Equal(
					t,
					[][]string{{cmdSMIGhostAlice, "exists semaphore:segment:{ghost}"}},
					store.commands(),
				)
			})
		})
	}
}

func (noPrimaries) MasterForKey(context.Context, string) (*redis.Client, error) {
	return nil, errNoPrimaries
}
