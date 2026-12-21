package redissegment_test

import (
	"context"
	"errors"
	"fmt"
	"math"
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
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

const (
	cmdSMIGhostAlice   = "smismember semaphore:segment:{ghost} alice"
	cmdExistsFlagAlice = "exists flag:alice"
	keyFlagAlice       = "flag:alice"
	segGone            = "gone"
	nameKeysLayout     = "keys layout"
	carolID            = "carol"
	segChurned         = "churned"
	segBeta            = "beta"
	segGhost           = "ghost"
	idAlice            = "alice"
	cmdSMIsMember      = "smismember"
	cmdExists          = "exists"
	cmdEval            = "eval"
	cmdEvalRO          = "eval_ro"
	cmdEvalSHA         = "evalsha"
	msgWrongType       = "WRONGTYPE"
	flagPrefix         = "flag:"
	msgProtocol1       = "redis segment: protocol: 1 of 1 lookups failed"
	keyBeta            = "semaphore:segment:{beta}"
	keyChurned         = "semaphore:segment:{churned}"
	cmdBeta            = "smismember " + keyBeta
	existsBeta         = "exists " + keyBeta
)

// healthTimeout is what the health and the failure counters name a timeout.
const healthTimeout = "timeout"

var (
	errDialFailed = errors.New("dial failed")
	// errDial is a transport failure: a [net.Error], as the failure of a connection is.
	errDial  = &net.OpError{Op: "dial", Net: "tcp", Err: errDialFailed}
	errNoRun = errors.New("must not be called")
)

// serverError is a reply error of the store (the interface that go-redis uses to tell them from network errors).
type serverError struct{ msg string }

// timeoutError is a network error that is a timeout.
type timeoutError struct{}

type failureCase struct {
	wantSentry  error
	store       *fakeStore
	ctx         func() (context.Context, context.CancelFunc)
	name        string
	wantMessage string
	lookups     []segment.Lookup
	wantStates  []segment.State
	timeout     time.Duration
	wantFailed  int
	wantPipes   int
	wantClass   redissegment.Class
}

type recorder struct {
	obs []redissegment.Observation
	mu  sync.Mutex
}

type multi []redissegment.Observer

// faultBackend arranges the faults of the conformance suite in front of the fake store.
type faultBackend struct {
	store   *fakeStore
	gate    chan struct{}
	entered chan struct{}
	failSeg map[string]bool
	mu      sync.Mutex
	failed  bool
}

// setRacer makes a set of the fake store appear when a command names its key.
type setRacer struct{ store *fakeStore }

// expiring is a context whose deadline passes when the test says so: the parent deadline of a call, without a clock.
type expiring struct {
	done chan struct{}
}

func (e serverError) Error() string { return e.msg }

func (serverError) RedisError() {}

func (timeoutError) Error() string { return "i/o timeout" }

func (timeoutError) Timeout() bool { return true }

func (timeoutError) Temporary() bool { return false }

// errParse is the error of go-redis for a reply that is not an integer.
func errParse() error {
	return &strconv.NumError{Func: "ParseInt", Num: "invalid", Err: strconv.ErrSyntax}
}

func lk(seg, id string) segment.Lookup { return segment.Lookup{Segment: seg, ID: id} }

func states(lookups []segment.Lookup) []segment.State {
	out := make([]segment.State, len(lookups))
	for i := range lookups {
		out[i] = lookups[i].State
	}

	return out
}

func twoSegments() map[string]redissegment.SegmentOptions {
	return map[string]redissegment.SegmentOptions{segBeta: {}, segChurned: {}}
}

func newProvider(t *testing.T, store *fakeStore, opts *redissegment.Options) *redissegment.Provider {
	t.Helper()

	prov, err := redissegment.New(store, opts)
	require.NoError(t, err)

	return prov
}

func TestContainsAnswers(t *testing.T) {
	t.Parallel()

	data := func() *fakeStore {
		return &fakeStore{
			sets: map[string]map[string]bool{
				keyBeta:    {idAlice: true, carolID: true},
				keyChurned: {carolID: true},
			},
			keys: map[string]bool{keyFlagAlice: true},
		}
	}

	tests := []struct {
		opts         *redissegment.Options
		name         string
		lookups      []segment.Lookup
		wantStates   []segment.State
		wantCommands [][]string
	}{
		{
			name: "member and not member of one set in one command",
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
			lookups:    []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed")},
			wantStates: []segment.State{segment.Member, segment.NotMember},
			wantCommands: [][]string{
				{cmdBeta + " alice zed", existsBeta},
			},
		},
		{
			name: "two segments interleaved keep their positions",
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
			lookups: []segment.Lookup{
				lk(segBeta, idAlice), lk(segChurned, idAlice), lk(segBeta, "zed"), lk(segChurned, carolID),
			},
			wantStates: []segment.State{segment.Member, segment.NotMember, segment.NotMember, segment.Member},
			wantCommands: [][]string{
				{
					cmdBeta + " alice zed",
					existsBeta,
					"smismember " + keyChurned + " alice carol",
					"exists " + keyChurned,
				},
			},
		},
		{
			name: "missing key is unknown by default",
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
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
			lookups:    []segment.Lookup{lk(segGhost, idAlice)},
			wantStates: []segment.State{segment.Unknown},
			wantCommands: [][]string{
				{cmdSMIGhostAlice, "exists semaphore:segment:{ghost}"},
			},
		},
		{
			name: "missing key is not member on request, without the exists command",
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				Segments:   map[string]redissegment.SegmentOptions{segGhost: {}},
				MissingKey: redissegment.MissingNotMember,
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			lookups:    []segment.Lookup{lk(segGhost, idAlice)},
			wantStates: []segment.State{segment.NotMember},
			wantCommands: [][]string{
				{cmdSMIGhostAlice},
			},
		},
		{
			name: "custom key and prefix",
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				KeyPrefix:  "prov:",
				Segments: map[string]redissegment.SegmentOptions{
					"a": {}, "b": {Key: keyBeta},
				},
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			lookups:    []segment.Lookup{lk("a", "x"), lk("b", idAlice)},
			wantStates: []segment.State{segment.Unknown, segment.Member},
			wantCommands: [][]string{
				{"smismember prov:{a} x", "exists prov:{a}", cmdBeta + " alice", existsBeta},
			},
		},
		{
			name: "keys layout is one exists per id",
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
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
				Script:     false,
			},
			lookups:    []segment.Lookup{lk("f", idAlice), lk("f", "zed")},
			wantStates: []segment.State{segment.Member, segment.NotMember},
			wantCommands: [][]string{
				{cmdExistsFlagAlice, "exists flag:zed"},
			},
		},
		{
			name: "keys layout default prefix, empty id is not asked",
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Segments:   map[string]redissegment.SegmentOptions{"f": {Layout: redissegment.LayoutKeys}},
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			lookups:    []segment.Lookup{lk("f", ""), lk("f", "x")},
			wantStates: []segment.State{segment.Unknown, segment.NotMember},
			wantCommands: [][]string{
				{"exists semaphore:segment:f:x"},
			},
		},
		{
			name: "set and keys segments share one pipeline",
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Segments: map[string]redissegment.SegmentOptions{
					segBeta: {}, "f": {Layout: redissegment.LayoutKeys, Key: flagPrefix},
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
			lookups:    []segment.Lookup{lk("f", idAlice), lk(segBeta, idAlice)},
			wantStates: []segment.State{segment.Member, segment.Member},
			wantCommands: [][]string{
				{cmdBeta + " alice", existsBeta, cmdExistsFlagAlice},
			},
		},
		{
			name: "segment that is not configured stays unknown and sends nothing",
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
			lookups:      []segment.Lookup{lk("other", idAlice)},
			wantStates:   []segment.State{segment.Unknown},
			wantCommands: [][]string{},
		},
		{
			name: "no lookups sends nothing",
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
			lookups:      []segment.Lookup{},
			wantStates:   []segment.State{},
			wantCommands: [][]string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := data()
			prov := newProvider(t, store, tt.opts)

			err := prov.Contains(context.Background(), tt.lookups)

			require.NoError(t, err)
			assert.Equal(t, tt.wantStates, states(tt.lookups))
			assert.Equal(t, tt.wantCommands, store.commands())
		})
	}
}

func TestContainsDoesNotChangeSegmentOrID(t *testing.T) {
	t.Parallel()

	store := &fakeStore{sets: map[string]map[string]bool{keyBeta: {idAlice: true}}}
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
	lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segChurned, "bob")}

	require.NoError(t, prov.Contains(context.Background(), lookups))

	assert.Equal(t, []segment.Lookup{
		{Segment: segBeta, ID: idAlice, State: segment.Member},
		{Segment: segChurned, ID: "bob", State: segment.Unknown, Absent: true},
	}, lookups)
}

func runFailureCases(t *testing.T, tests []failureCase) {
	t.Helper()

	for idx := range tests {
		tt := &tests[idx]

		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.Background(), context.CancelFunc(func() {})
			if tt.ctx != nil {
				ctx, cancel = tt.ctx()
			}

			defer cancel()

			prov := newProvider(t, tt.store, &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Timeout:    tt.timeout,
				Segments: map[string]redissegment.SegmentOptions{
					segBeta: {}, segChurned: {}, "f": {Layout: redissegment.LayoutKeys, Key: flagPrefix},
				},
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Script:     false,
			})

			err := prov.Contains(ctx, tt.lookups)

			var lookupErr *redissegment.LookupError

			require.ErrorAs(t, err, &lookupErr)
			assert.Equal(t, tt.wantClass, lookupErr.Class)
			assert.Equal(t, tt.wantFailed, lookupErr.Failed)
			assert.Len(t, tt.lookups, lookupErr.Total)
			require.ErrorIs(t, err, tt.wantSentry)
			assert.Equal(t, tt.wantMessage, err.Error())
			assert.Equal(t, tt.wantStates, states(tt.lookups))
			assert.Len(t, tt.store.commands(), tt.wantPipes)
		})
	}
}

func failureSetBeta() map[string]map[string]bool {
	return map[string]map[string]bool{keyBeta: {idAlice: true}, keyChurned: {carolID: true}}
}

func TestContainsFailures(t *testing.T) {
	t.Parallel()

	setBeta := failureSetBeta()

	runFailureCases(t, []failureCase{
		{
			name:        "connection error leaves everything unknown",
			store:       &fakeStore{sets: setBeta, exec: func(context.Context) error { return errDial }},
			lookups:     []segment.Lookup{lk(segBeta, idAlice), lk(segChurned, carolID)},
			wantStates:  []segment.State{segment.Unknown, segment.Unknown},
			wantClass:   redissegment.ClassUnavailable,
			wantSentry:  redissegment.ErrUnavailable,
			wantFailed:  2,
			wantPipes:   1,
			wantMessage: msgUnavailable2of2,
		},
		{
			name: "server error on every command",
			store: &fakeStore{
				sets: setBeta,
				reply: func([]any) *fakeReply {
					return &fakeReply{err: serverError{msg: "NOPERM this user has no permissions"}}
				},
			},
			lookups:     []segment.Lookup{lk(segBeta, idAlice)},
			wantStates:  []segment.State{segment.Unknown},
			wantClass:   redissegment.ClassServer,
			wantSentry:  redissegment.ErrServer,
			wantFailed:  1,
			wantPipes:   1,
			wantMessage: "redis segment: server: 1 of 1 lookups failed",
		},
		{
			name: "one segment fails, the other keeps its answers",
			store: &fakeStore{
				sets: setBeta,
				reply: func(args []any) *fakeReply {
					if args[1] == keyChurned {
						return &fakeReply{err: serverError{msg: msgWrongType}}
					}

					return nil
				},
			},
			lookups:     []segment.Lookup{lk(segBeta, idAlice), lk(segChurned, carolID), lk(segBeta, "zed")},
			wantStates:  []segment.State{segment.Member, segment.Unknown, segment.NotMember},
			wantClass:   redissegment.ClassServer,
			wantSentry:  redissegment.ErrServer,
			wantFailed:  1,
			wantPipes:   1,
			wantMessage: "redis segment: server: 1 of 3 lookups failed",
		},
		{
			name: "the key check fails: members are certain, the others unknown",
			store: &fakeStore{
				sets: setBeta,
				reply: func(args []any) *fakeReply {
					if args[0] == cmdExists {
						return &fakeReply{err: errDial}
					}

					return nil
				},
			},
			lookups:     []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed")},
			wantStates:  []segment.State{segment.Member, segment.Unknown},
			wantClass:   redissegment.ClassUnavailable,
			wantSentry:  redissegment.ErrUnavailable,
			wantFailed:  1,
			wantPipes:   1,
			wantMessage: msgUnavailable1of2,
		},
		{
			name: "key check with a wrong reply type",
			store: &fakeStore{
				sets: setBeta,
				reply: func(args []any) *fakeReply {
					if args[0] == cmdExists {
						return &fakeReply{value: "yes"}
					}

					return nil
				},
			},
			lookups:     []segment.Lookup{lk(segBeta, "zed")},
			wantStates:  []segment.State{segment.Unknown},
			wantClass:   redissegment.ClassProtocol,
			wantSentry:  redissegment.ErrProtocol,
			wantFailed:  1,
			wantPipes:   1,
			wantMessage: msgProtocol1,
		},
	})
}

func TestContainsReplyFailures(t *testing.T) {
	t.Parallel()

	setBeta := failureSetBeta()

	runFailureCases(t, []failureCase{
		{
			name: "wrong reply type",
			store: &fakeStore{
				sets:  setBeta,
				reply: func([]any) *fakeReply { return &fakeReply{value: "OK"} },
			},
			lookups:     []segment.Lookup{lk(segBeta, idAlice)},
			wantStates:  []segment.State{segment.Unknown},
			wantClass:   redissegment.ClassProtocol,
			wantSentry:  redissegment.ErrProtocol,
			wantFailed:  1,
			wantPipes:   1,
			wantMessage: msgProtocol1,
		},
		{
			name: "reply with the wrong number of answers",
			store: &fakeStore{
				sets: setBeta,
				reply: func(args []any) *fakeReply {
					if args[0] == cmdSMIsMember {
						return &fakeReply{value: []any{int64(1)}}
					}

					return nil
				},
			},
			lookups:     []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed")},
			wantStates:  []segment.State{segment.Unknown, segment.Unknown},
			wantClass:   redissegment.ClassProtocol,
			wantSentry:  redissegment.ErrProtocol,
			wantFailed:  2,
			wantPipes:   1,
			wantMessage: "redis segment: protocol: 2 of 2 lookups failed",
		},
		{
			name: "reply with an answer that is not 0 or 1",
			store: &fakeStore{
				sets: setBeta,
				reply: func(args []any) *fakeReply {
					if args[0] == cmdSMIsMember {
						return &fakeReply{value: []any{int64(7)}}
					}

					return nil
				},
			},
			lookups:     []segment.Lookup{lk(segBeta, idAlice)},
			wantStates:  []segment.State{segment.Unknown},
			wantClass:   redissegment.ClassProtocol,
			wantSentry:  redissegment.ErrProtocol,
			wantFailed:  1,
			wantPipes:   1,
			wantMessage: msgProtocol1,
		},
		{
			name: "nil reply",
			store: &fakeStore{
				sets:  setBeta,
				reply: func([]any) *fakeReply { return &fakeReply{} },
			},
			lookups:     []segment.Lookup{lk(segBeta, idAlice)},
			wantStates:  []segment.State{segment.Unknown},
			wantClass:   redissegment.ClassProtocol,
			wantSentry:  redissegment.ErrProtocol,
			wantFailed:  1,
			wantPipes:   1,
			wantMessage: msgProtocol1,
		},
		{
			name: "keys layout reply that is not an integer",
			store: &fakeStore{
				reply: func([]any) *fakeReply { return &fakeReply{value: "x"} },
			},
			lookups:     []segment.Lookup{lk("f", idAlice)},
			wantStates:  []segment.State{segment.Unknown},
			wantClass:   redissegment.ClassProtocol,
			wantSentry:  redissegment.ErrProtocol,
			wantFailed:  1,
			wantPipes:   1,
			wantMessage: msgProtocol1,
		},
		{
			name: "keys layout error on one id",
			store: &fakeStore{
				keys: map[string]bool{keyFlagAlice: true},
				reply: func(args []any) *fakeReply {
					if args[1] == "flag:zed" {
						return &fakeReply{err: errDial}
					}

					return nil
				},
			},
			lookups:     []segment.Lookup{lk("f", idAlice), lk("f", "zed")},
			wantStates:  []segment.State{segment.Member, segment.Unknown},
			wantClass:   redissegment.ClassUnavailable,
			wantSentry:  redissegment.ErrUnavailable,
			wantFailed:  1,
			wantPipes:   1,
			wantMessage: msgUnavailable1of2,
		},
		{
			name: "the per-call timeout passes",
			store: &fakeStore{sets: setBeta, exec: func(ctx context.Context) error {
				<-ctx.Done()

				return ctx.Err()
			}},
			timeout:     time.Nanosecond,
			lookups:     []segment.Lookup{lk(segBeta, idAlice)},
			wantStates:  []segment.State{segment.Unknown},
			wantClass:   redissegment.ClassTimeout,
			wantSentry:  redissegment.ErrTimeout,
			wantFailed:  1,
			wantPipes:   1,
			wantMessage: "redis segment: timeout: 1 of 1 lookups failed",
		},
		{
			name:        "a network timeout is a timeout",
			store:       &fakeStore{sets: setBeta, exec: func(context.Context) error { return timeoutError{} }},
			lookups:     []segment.Lookup{lk(segBeta, idAlice)},
			wantStates:  []segment.State{segment.Unknown},
			wantClass:   redissegment.ClassTimeout,
			wantSentry:  redissegment.ErrTimeout,
			wantFailed:  1,
			wantPipes:   1,
			wantMessage: "redis segment: timeout: 1 of 1 lookups failed",
		},
		{
			name:  "the context ends before the call: nothing is sent",
			store: &fakeStore{sets: setBeta, exec: func(context.Context) error { return errNoRun }},
			ctx: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()

				return ctx, cancel
			},
			lookups:     []segment.Lookup{lk(segBeta, idAlice)},
			wantStates:  []segment.State{segment.Unknown},
			wantClass:   redissegment.ClassCanceled,
			wantSentry:  redissegment.ErrCanceled,
			wantFailed:  1,
			wantPipes:   0,
			wantMessage: "redis segment: canceled: 1 of 1 lookups failed",
		},
		{
			name:        "a context error that is not from the caller is a cancel",
			store:       &fakeStore{sets: setBeta, exec: func(context.Context) error { return context.Canceled }},
			lookups:     []segment.Lookup{lk(segBeta, idAlice)},
			wantStates:  []segment.State{segment.Unknown},
			wantClass:   redissegment.ClassCanceled,
			wantSentry:  redissegment.ErrCanceled,
			wantFailed:  1,
			wantPipes:   1,
			wantMessage: "redis segment: canceled: 1 of 1 lookups failed",
		},
	})
}

func TestContainsCancelMidCall(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := &fakeStore{
		sets: map[string]map[string]bool{keyBeta: {idAlice: true}},
		exec: func(context.Context) error {
			cancel()

			return context.Canceled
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
	lookups := []segment.Lookup{lk(segBeta, idAlice)}

	err := prov.Contains(ctx, lookups)

	require.ErrorIs(t, err, redissegment.ErrCanceled)
	assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))
}

func TestErrorMessageHasNoIDsNorKeys(t *testing.T) {
	t.Parallel()

	store := &fakeStore{exec: func(context.Context) error { return serverError{msg: "secret-key alice"} }}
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

	err := prov.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)})

	require.Error(t, err)
	assert.Equal(t, "redis segment: server: 1 of 1 lookups failed", err.Error())
	assert.NotContains(t, err.Error(), idAlice)
	assert.NotContains(t, err.Error(), "secret-key")
}

func TestContainsObserver(t *testing.T) {
	t.Parallel()

	setBeta := map[string]map[string]bool{keyBeta: {idAlice: true}}

	tests := []struct {
		store         *fakeStore
		wantStatsFail map[string]uint64
		name          string
		lookups       []segment.Lookup
		wantObserved  redissegment.Observation
		wantFailure   redissegment.Class
	}{
		{
			name:    "answered",
			store:   &fakeStore{sets: setBeta},
			lookups: []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed")},
			wantObserved: redissegment.Observation{
				Lookups: 2, Answered: 2, Unknown: 0, RoundTrips: 1,
			},
			wantStatsFail: map[string]uint64{},
		},
		{
			name:    "failed",
			store:   &fakeStore{exec: func(context.Context) error { return errDial }},
			lookups: []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed")},
			wantObserved: redissegment.Observation{
				Lookups: 2, Unknown: 2, RoundTrips: 1, Failure: redissegment.ClassUnavailable,
			},
			wantStatsFail: map[string]uint64{classUnavailable: 1},
		},
		{
			name:    "nothing to ask",
			store:   &fakeStore{},
			lookups: []segment.Lookup{lk("other", "x")},
			wantObserved: redissegment.Observation{
				Lookups: 1, Unknown: 1,
			},
			wantStatsFail: map[string]uint64{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rec := &recorder{}
			counters := &redissegment.Counters{}
			prov := newProvider(t, tt.store, &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Segments:   twoSegments(),
				Observer:   multi{rec, counters},
				Primaries:  nil,
				Sockets:    nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			})

			testhelpers.LogError(t, prov.Contains(context.Background(), tt.lookups))

			got := rec.all()
			require.Len(t, got, 1)

			got[0].Duration = 0
			assert.Equal(t, tt.wantObserved, got[0])

			stats := counters.Snapshot()
			assert.Equal(t, uint64(1), stats.Calls)
			assert.Equal(t, uint64(max(tt.wantObserved.Lookups, 0)), stats.Lookups)
			assert.Equal(t, uint64(max(tt.wantObserved.Answered, 0)), stats.Answered)
			assert.Equal(t, uint64(max(tt.wantObserved.Unknown, 0)), stats.Unknown)
			assert.Equal(t, uint64(max(tt.wantObserved.RoundTrips, 0)), stats.RoundTrips)
			assert.Equal(t, tt.wantStatsFail, stats.Failures)
		})
	}
}

func TestNoLookupsIsNotObserved(t *testing.T) {
	t.Parallel()

	rec := &recorder{}
	prov := newProvider(
		t,
		&fakeStore{},
		&redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			MissingKey: redissegment.MissingUnknown,
			Observer:   rec,
			Primaries:  nil,
			Sockets:    nil,
			Segments:   nil,
			Atomic:     nil,
			KeyPrefix:  "",
			MaxIDBytes: 0,
			Timeout:    0,
			Script:     false,
		},
	)

	require.NoError(t, prov.Contains(context.Background(), nil))
	assert.Empty(t, rec.all())
}

func (r *recorder) Observe(o redissegment.Observation) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.obs = append(r.obs, o)
}

func (r *recorder) all() []redissegment.Observation {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]redissegment.Observation{}, r.obs...)
}

func (m multi) Observe(o redissegment.Observation) {
	for _, each := range m {
		each.Observe(o)
	}
}

func TestContainsConcurrent(t *testing.T) {
	t.Parallel()

	store := &fakeStore{sets: map[string]map[string]bool{keyBeta: {idAlice: true}}}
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

	const workers = 16

	var wg sync.WaitGroup

	got := make([][]segment.State, workers)
	errs := make([]error, workers)

	for worker := range workers {
		wg.Go(func() {
			lookups := []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed"), lk(segChurned, idAlice)}
			errs[worker] = prov.Contains(context.Background(), lookups)
			got[worker] = states(lookups)
		})
	}

	wg.Wait()

	want := []segment.State{segment.Member, segment.NotMember, segment.Unknown}

	for worker := range workers {
		require.NoError(t, errs[worker])
		assert.Equal(t, want, got[worker])
	}

	assert.Len(t, store.commands(), workers)
}

func TestOptionsValidation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		client  redissegment.Client
		wantErr error
		opts    *redissegment.Options
		name    string
	}{
		{
			name:   "valid",
			client: &fakeStore{},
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
		},
		{name: "nil client", wantErr: redissegment.ErrNilClient},
		{
			name:    "no options leave the deployment unstated",
			client:  &fakeStore{},
			wantErr: redissegment.ErrInvalidOptions,
		},
		{
			name:   "a stated deployment is the defaults",
			client: &fakeStore{},
			opts: &redissegment.Options{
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
			name:   "negative timeout",
			client: &fakeStore{},
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Timeout:    -1,
				Primaries:  nil,
				Sockets:    nil,
				Segments:   nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Script:     false,
			},
			wantErr: redissegment.ErrInvalidOptions,
		},
		{
			name:   "bad missing key",
			client: &fakeStore{},
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: "x",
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
			wantErr: redissegment.ErrInvalidOptions,
		},
		{
			name: "bad missing key of a segment", client: &fakeStore{}, opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				Segments:   map[string]redissegment.SegmentOptions{"a": {MissingKey: "x"}},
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
			wantErr: redissegment.ErrInvalidOptions,
		},
		{
			name:   "bad segment name",
			client: &fakeStore{},
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Segments:   map[string]redissegment.SegmentOptions{"Bad Name": {}},
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantErr: redissegment.ErrInvalidOptions,
		},
		{
			name:   "bad layout",
			client: &fakeStore{},
			opts: &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Segments:   map[string]redissegment.SegmentOptions{"a": {Layout: "x"}},
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			},
			wantErr: redissegment.ErrInvalidOptions,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			prov, err := redissegment.New(tt.client, tt.opts)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, prov)

				return
			}

			require.NoError(t, err)
			assert.NotNil(t, prov)
			assert.NoError(t, prov.Close())
		})
	}
}

func TestDial(t *testing.T) {
	t.Parallel()

	_, err := redissegment.Dial(
		nil,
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
	require.ErrorIs(t, err, redissegment.ErrNilClient)

	_, err = redissegment.Dial(
		&redis.UniversalOptions{Addrs: []string{unreachableAddr}},
		&redissegment.Options{
			Deployment: redissegment.DeploymentStandalone,
			MissingKey: redissegment.MissingUnknown,
			Timeout:    -1,
			Primaries:  nil,
			Sockets:    nil,
			Segments:   nil,
			Observer:   nil,
			Atomic:     nil,
			KeyPrefix:  "",
			MaxIDBytes: 0,
			Script:     false,
		},
	)
	require.ErrorIs(t, err, redissegment.ErrInvalidOptions)

	prov, err := redissegment.Dial(
		&redis.UniversalOptions{Addrs: []string{unreachableAddr}},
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
	require.NoError(t, err)
	require.NoError(t, prov.Close())
}

func TestClassAndLookupError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantSentry error
		wantString string
		class      redissegment.Class
	}{
		{class: redissegment.ClassNone, wantString: "none", wantSentry: nil},
		{class: redissegment.ClassCanceled, wantString: "canceled", wantSentry: redissegment.ErrCanceled},
		{class: redissegment.ClassTimeout, wantString: "timeout", wantSentry: redissegment.ErrTimeout},
		{class: redissegment.ClassUnavailable, wantString: classUnavailable, wantSentry: redissegment.ErrUnavailable},
		{class: redissegment.ClassServer, wantString: "server", wantSentry: redissegment.ErrServer},
		{class: redissegment.ClassProtocol, wantString: "protocol", wantSentry: redissegment.ErrProtocol},
		{class: redissegment.Class(99), wantString: "invalid", wantSentry: nil},
	}

	for _, tt := range tests {
		t.Run(tt.wantString, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantString, tt.class.String())
			assert.Equal(t, tt.wantSentry, (&redissegment.LookupError{Class: tt.class}).Unwrap())
		})
	}

	assert.Equal(t, []redissegment.Class{
		redissegment.ClassCanceled, redissegment.ClassTimeout, redissegment.ClassUnavailable,
		redissegment.ClassServer, redissegment.ClassProtocol,
	}, redissegment.Classes())
}

func TestCountersIgnoreInvalidValues(t *testing.T) {
	t.Parallel()

	c := &redissegment.Counters{}
	c.Observe(
		redissegment.Observation{Lookups: -1, Answered: -1, Unknown: -1, RoundTrips: -1, Duration: -1, Failure: 99},
	)

	assert.Equal(t, redissegment.Stats{Calls: 1, Failures: map[string]uint64{}}, c.Snapshot())
}

func newFaultBackend(store *fakeStore) *faultBackend {
	backend := &faultBackend{store: store, failSeg: map[string]bool{}}

	store.exec = backend.exec
	store.reply = backend.reply

	return backend
}

func (b *faultBackend) Fail() {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.failed = true
}

func (b *faultBackend) FailSegment(name string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.failSeg[name] = true
}

func (b *faultBackend) Hang() <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.gate, b.entered = make(chan struct{}), make(chan struct{}, 64)

	return b.entered
}

func (b *faultBackend) Release() {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.gate != nil {
		close(b.gate)

		b.gate = nil
	}
}

func (b *faultBackend) Heal() {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.failed = false
	b.failSeg = map[string]bool{}
}

func (r setRacer) LoadDuringLookup(seg string, members []string) {
	key := "seg:{" + seg + "}"

	r.store.mu.Lock()
	defer r.store.mu.Unlock()

	delete(r.store.sets, key)

	if r.store.late == nil {
		r.store.late = map[string][]string{}
	}

	r.store.late[key] = members
}

func TestProviderConformsOnTheFakeStore(t *testing.T) {
	t.Parallel()

	layouts := []struct {
		name   string
		layout redissegment.Layout
	}{
		{name: "set layout", layout: redissegment.LayoutSet},
		{name: nameKeysLayout, layout: redissegment.LayoutKeys},
	}

	for _, tt := range layouts {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			segmenttest.Run(t, func(data segmenttest.Data) (segmenttest.Fixture, error) {
				return fakeStoreFixture(tt.layout, data)
			}, nil)
		})
	}
}

// fakeStoreFixture serves the data from a fake store in the layout.
func fakeStoreFixture(layout redissegment.Layout, data segmenttest.Data) (segmenttest.Fixture, error) {
	store := &fakeStore{sets: map[string]map[string]bool{}, keys: map[string]bool{}}
	segs := map[string]redissegment.SegmentOptions{}

	for name, ids := range data {
		if layout == redissegment.LayoutSet {
			segs[name] = redissegment.SegmentOptions{Key: "seg:{" + name + "}"}
			store.sets["seg:{"+name+"}"] = map[string]bool{}

			for _, id := range ids {
				store.sets["seg:{"+name+"}"][id] = true
			}

			continue
		}

		segs[name] = redissegment.SegmentOptions{
			Layout: redissegment.LayoutKeys,
			Key:    "seg:" + name + ":",
		}

		for _, id := range ids {
			store.keys["seg:"+name+":"+id] = true
		}
	}

	prov, err := redissegment.New(
		store,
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
	if err != nil {
		return segmenttest.Fixture{}, fmt.Errorf("new: %w", err)
	}

	backend := newFaultBackend(store)

	fixture := segmenttest.Fixture{
		Provider: prov,
		Missing:  segment.MissingUnknown,
		Backend:  backend,
		Close:    backend.Release,
	}

	if layout == redissegment.LayoutSet {
		fixture.Racer = setRacer{store: store}
	}

	return fixture, nil
}

// keyOf is the key a command works on: the second argument, the fourth for a script.
func keyOf(args []any) string {
	pos := 1
	if name, _ := args[0].(string); strings.HasPrefix(name, "eval") {
		pos = 3
	}

	if len(args) <= pos {
		return "" // a command without a key, such as the probe of Init
	}

	key, _ := args[pos].(string)

	return key
}

func (b *faultBackend) exec(ctx context.Context) error {
	b.mu.Lock()
	gate, entered, failed := b.gate, b.entered, b.failed
	b.mu.Unlock()

	if entered != nil {
		entered <- struct{}{}
	}

	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return fmt.Errorf("context: %w", ctx.Err())
		}
	}

	if failed {
		return errDial
	}

	return nil
}

func (b *faultBackend) reply(args []any) *fakeReply {
	key := keyOf(args)

	b.mu.Lock()
	defer b.mu.Unlock()

	for seg := range b.failSeg {
		if strings.Contains(key, seg) {
			return &fakeReply{err: serverError{msg: msgWrongType}}
		}
	}

	return nil
}

func newExpiring() (*expiring, func()) {
	ctx := &expiring{done: make(chan struct{})}

	return ctx, func() { close(ctx.done) }
}

func (e *expiring) Done() <-chan struct{} { return e.done }

func (*expiring) Deadline() (time.Time, bool) { return time.Time{}, false }

func (*expiring) Value(any) any { return nil }

func (e *expiring) Err() error {
	select {
	case <-e.done:
		return context.DeadlineExceeded
	default:
		return nil
	}
}

// inflight runs a call, waits until the store holds it, runs after, and returns the error of the call.
func inflight(ctx context.Context, t *testing.T, prov *redissegment.Provider, hold *gate, after func()) error {
	t.Helper()

	errs := make(chan error, 1)

	go func() { errs <- prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)}) }()

	hold.waitEntered(t)
	after()

	return <-errs
}

// What each way a call can end reports, the same table as in valkeysegment: a deadline that passed is a timeout (the
// store was too slow, a failure of the store); a call that its caller left (cancelled, or the provider was shut down)
// is a cancel, which is neither a timeout nor a failure of the store.
func TestCallEndings(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call         func(t *testing.T, prov *redissegment.Provider, hold *gate) error
		name         string
		wantHealth   string
		timeout      time.Duration
		wantClass    redissegment.Class
		wantDeadline bool
		wantTimeouts uint64
		wantCanceled uint64
	}{
		{
			name: "the deadline of the call passed", timeout: time.Nanosecond,
			call: func(t *testing.T, prov *redissegment.Provider, _ *gate) error {
				t.Helper()

				return prov.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)})
			},
			wantClass: redissegment.ClassTimeout, wantHealth: healthTimeout, wantTimeouts: 1,
		},
		{
			name: "the caller cancelled before the call", timeout: time.Hour,
			call: func(t *testing.T, prov *redissegment.Provider, _ *gate) error {
				t.Helper()

				ctx, cancel := context.WithCancel(context.Background())
				cancel()

				return prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)})
			},
			wantClass: redissegment.ClassCanceled, wantCanceled: 1,
		},
		{
			name: "the deadline of the caller had passed before the call", timeout: time.Hour,
			call: func(t *testing.T, prov *redissegment.Provider, _ *gate) error {
				t.Helper()

				ctx, expire := newExpiring()
				expire()

				return prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)})
			},
			wantClass: redissegment.ClassCanceled, wantDeadline: true, wantCanceled: 1,
		},
		{
			name: "the caller cancelled during the call", timeout: time.Hour,
			call: func(t *testing.T, prov *redissegment.Provider, hold *gate) error {
				t.Helper()

				ctx, cancel := context.WithCancel(context.Background())

				return inflight(ctx, t, prov, hold, cancel)
			},
			wantClass: redissegment.ClassCanceled, wantCanceled: 1,
		},
		{
			name: "the deadline of the caller passed during the call", timeout: time.Hour,
			call: func(t *testing.T, prov *redissegment.Provider, hold *gate) error {
				t.Helper()

				ctx, expire := newExpiring()

				return inflight(ctx, t, prov, hold, expire)
			},
			wantClass: redissegment.ClassCanceled, wantDeadline: true, wantCanceled: 1,
		},
		{
			name: "the provider was shut down during the call", timeout: time.Hour,
			call: func(t *testing.T, prov *redissegment.Provider, hold *gate) error {
				t.Helper()

				return inflight(context.Background(), t, prov, hold, func() {
					expired, cancel := context.WithCancel(context.Background())
					cancel()

					require.ErrorIs(t, prov.Shutdown(expired), context.Canceled)
				})
			},
			wantClass: redissegment.ClassCanceled, wantCanceled: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			hold := newGate(t)
			counters := &redissegment.Counters{}
			store := &fakeStore{sets: map[string]map[string]bool{keyBeta: {idAlice: true}}, exec: hold.holdCtx}
			prov := newProvider(t, store, &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown,
				Segments:   twoSegments(),
				Observer:   counters,
				Timeout:    tt.timeout,
				Primaries:  nil,
				Sockets:    nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Script:     false,
			})

			err := tt.call(t, prov, hold)

			var lookupErr *redissegment.LookupError

			require.ErrorAs(t, err, &lookupErr)
			assert.Equal(t, tt.wantClass, lookupErr.Class)
			assert.Equal(
				t,
				tt.wantClass == redissegment.ClassCanceled && !tt.wantDeadline,
				errors.Is(err, context.Canceled),
			)
			assert.Equal(t, tt.wantClass == redissegment.ClassTimeout || tt.wantDeadline,
				errors.Is(err, context.DeadlineExceeded))
			assert.Equal(t, tt.wantHealth, prov.Health().Failure)

			stats := counters.Snapshot()

			assert.Equal(t, tt.wantTimeouts, stats.Failures[healthTimeout])
			assert.Equal(t, tt.wantCanceled, stats.Canceled)
			assert.Len(t, stats.Failures, int(min(tt.wantTimeouts, math.MaxInt64)), "no other class moved")
		})
	}
}

// A call that the caller left changes nothing in the health of the provider: after a success it stays ready and
// healthy, after a timeout the timeout stays what the health reports.
func TestACancelledCallLeavesTheHealth(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		beforeErr  error
		wantHealth string
		wantReady  bool
	}{
		{name: "after a success", wantReady: true},
		{name: "after a timeout", beforeErr: context.DeadlineExceeded, wantHealth: healthTimeout},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := &fakeStore{sets: map[string]map[string]bool{keyBeta: {idAlice: true}}}
			if tt.beforeErr != nil {
				store.exec = func(context.Context) error { return tt.beforeErr }
			}

			prov := newProvider(t, store, &redissegment.Options{
				Deployment: redissegment.DeploymentStandalone,
				MissingKey: redissegment.MissingUnknown, Segments: twoSegments(),
				Primaries:  nil,
				Sockets:    nil,
				Observer:   nil,
				Atomic:     nil,
				KeyPrefix:  "",
				MaxIDBytes: 0,
				Timeout:    0,
				Script:     false,
			})

			testhelpers.LogError(t, prov.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)}))

			ctx, cancel := context.WithCancel(context.Background())
			cancel()

			lookups := []segment.Lookup{lk(segBeta, idAlice)}
			require.ErrorIs(t, prov.Contains(ctx, lookups), context.Canceled)
			assert.Equal(
				t,
				[]segment.State{segment.Unknown},
				states(lookups),
				"no answer is made up for a lookup that was not asked",
			)
			assert.Equal(t, segment.Health{Ready: tt.wantReady, Failure: tt.wantHealth}, prov.Health())
		})
	}
}
