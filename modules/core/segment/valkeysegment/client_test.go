package valkeysegment_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

const (
	cmdEXISTS      = "EXISTS"
	cmdSMISMEMBER  = "SMISMEMBER"
	cmdSCARD       = "SCARD"
	cmdEXEC        = "EXEC"
	replyOneIn     = "*1\r\n:1\r\n"
	replyWrongType = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
)

const txNames = "MULTI EXISTS SMISMEMBER EXEC"

const closeBound = 10 * time.Second

// ordinaryLatency is the time that each reply of the handshake takes on the link of the test: a TLS link to another
// region, or a loaded host. It is a tenth of the lowest ConnWriteTimeout, so a runner that pauses for most of a
// second between valkey-go reading its clock and the budget being measured still passes the rows that must connect.
const ordinaryLatency = 100 * time.Millisecond

// healthTimeout is what the health and the failure counters name a timeout.
const (
	healthTimeout     = "timeout"
	healthUnavailable = "unavailable"
)

var errRefusedDial = errors.New("the test dialer refuses every connection")

// recorder is a client that keeps the names and slots of the commands of every DoMulti (valkey-go recycles the
// commands once they are sent), and reports the mode that the test gives it.
type recorder struct {
	valkey.Client

	mode  valkey.ClientMode
	names []string // one entry for each DoMulti: its command names, space separated
	slots [][]uint16
	mu    sync.Mutex
}

// gateClient holds every DoMulti until the test lets them go, and counts how many are in flight.
type gateClient struct {
	valkey.Client

	reached  chan struct{}
	release  chan struct{}
	inflight atomic.Int32
	// held counts the calls that are held after their peak was recorded: a test that reads the peak waits on it and
	// not on inflight, which a call raises before it records the peak.
	held     atomic.Int32
	peak     atomic.Int32
	calls    atomic.Int32
	once     sync.Once
	openOnce sync.Once
}

// closeClient is a client whose Close ends when the test releases it. It never serves a command.
type closeClient struct {
	valkey.Client

	hold    chan struct{} // Close waits for it to be closed, when it is not nil
	started chan struct{}
	done    chan struct{}
	closes  atomic.Int32
	once    sync.Once
}

// slowLink is a connection to a healthy store on a link with a fixed latency. It never sleeps: a read under a
// deadline whose budget is shorter than the latency fails as a timeout, a read under a longer budget (or none) is
// served at once. The budget is the time that valkey-go leaves between its own reading of the clock and the deadline
// it sets, measured as SetDeadline is entered (the next statement of the same goroutine): it does not move with the
// scheduling of the test, and it stays in the time domain of the deadline, which valkey-go sets from the real clock.
type slowLink struct {
	net.Conn

	budget  atomic.Int64 // nanoseconds, zero when there is no deadline
	latency time.Duration
}

// gatedDeadline passes no deadline to the connection until armed is set.
type gatedDeadline struct {
	net.Conn

	armed *atomic.Bool
}

// expiring is a context whose deadline passes when the test says so: the parent deadline of a call, without a clock.
type expiring struct {
	done chan struct{}
}

func TestOptionsAtomic(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		wantStates    []segment.State
		lookups       []segment.Lookup
		wantMulti     int
		wantExec      int
		disable       bool
		removeBetween bool
	}{
		{
			name:       "a member of an existing set",
			lookups:    []segment.Lookup{lk(segBeta, idAlice)},
			wantStates: []segment.State{segment.Member},
			wantMulti:  1, wantExec: 1,
		},
		{
			name:       "a non-member of an existing set",
			lookups:    []segment.Lookup{lk(segBeta, "zed")},
			wantStates: []segment.State{segment.NotMember},
			wantMulti:  1, wantExec: 1,
		},
		{
			name:       "a set that does not exist is unknown",
			lookups:    []segment.Lookup{lk(segGhost, idAlice)},
			wantStates: []segment.State{segment.Unknown},
			wantMulti:  1, wantExec: 1,
		},
		{
			name:          "a set removed between the commands is never a non-member",
			lookups:       []segment.Lookup{lk(segBeta, idAlice), lk(segBeta, "zed")},
			wantStates:    []segment.State{segment.Unknown, segment.Unknown},
			wantMulti:     1,
			wantExec:      1,
			removeBetween: true,
		},
		{
			name:       "off: a member of an existing set",
			lookups:    []segment.Lookup{lk(segBeta, idAlice)},
			wantStates: []segment.State{segment.Member},
			disable:    true,
		},
		{
			name:          "off: a set removed between the commands answers not-a-member",
			lookups:       []segment.Lookup{lk(segBeta, "zed")},
			wantStates:    []segment.State{segment.NotMember},
			disable:       true,
			removeBetween: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)

			if tt.removeBetween {
				srv.OnCommand(func(name string) {
					if name == cmdEXISTS {
						srv.removeSet(keyBeta)
					}
				})
			}

			opts := atomicOptions(nil)
			if tt.disable {
				opts.Atomic = new(false)
			}

			prov := newProvider(t, srv, opts)

			require.NoError(t, prov.Contains(context.Background(), tt.lookups))
			assert.Equal(t, tt.wantStates, states(tt.lookups))
			assert.Equal(t, tt.wantMulti, srv.count("multi"), "MULTI")
			assert.Equal(t, tt.wantExec, srv.count("exec"), cmdEXEC)
			assert.Equal(t, 1, srv.count("exists"), "one EXISTS")
			assert.Equal(t, 1, srv.count("smismember"), "one SMISMEMBER")
		})
	}
}

func TestProviderContainsRejectsAReplyOfTheWrongShape(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantSentry error
		name       string
		command    string
		reply      string
		wantFailed int
		wantClass  valkeysegment.Class
	}{
		{
			name: "an EXEC array of the wrong length", command: cmdEXEC, reply: replyOneIn,
			wantClass: valkeysegment.ClassProtocol, wantSentry: valkeysegment.ErrProtocol, wantFailed: 1,
		},
		{
			name: "an EXISTS that is a string inside EXEC", command: cmdEXEC, reply: "*2\r\n$1\r\n1\r\n*1\r\n:1\r\n",
			wantClass: valkeysegment.ClassProtocol, wantSentry: valkeysegment.ErrProtocol, wantFailed: 1,
		},
		{
			name: "an EXISTS that is not 0 or 1 inside EXEC", command: cmdEXEC, reply: "*2\r\n:7\r\n*1\r\n:1\r\n",
			wantClass: valkeysegment.ClassProtocol, wantSentry: valkeysegment.ErrProtocol, wantFailed: 1,
		},
		{
			name: "a nil EXEC (aborted) is a protocol error", command: cmdEXEC, reply: "_\r\n",
			wantClass: valkeysegment.ClassProtocol, wantSentry: valkeysegment.ErrProtocol, wantFailed: 1,
		},
		{
			name: "an error reply of SMISMEMBER inside EXEC fails its lookups", command: cmdEXEC,
			reply:     "*2\r\n:1\r\n-WRONGTYPE bad\r\n",
			wantClass: valkeysegment.ClassServer, wantSentry: valkeysegment.ErrServer, wantFailed: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			opts := atomicOptions(nil)
			prov := newProvider(t, srv, opts)

			srv.answerOnly(tt.command, tt.reply)

			lookups := []segment.Lookup{lk(segBeta, idAlice)}
			err := prov.Contains(context.Background(), lookups)

			require.ErrorIs(t, err, tt.wantSentry)

			var lookupErr *valkeysegment.LookupError

			require.ErrorAs(t, err, &lookupErr)
			assert.Equal(t, tt.wantClass, lookupErr.Class)
			assert.Equal(t, tt.wantFailed, lookupErr.Failed)
			assert.Equal(t, []segment.State{segment.Unknown}, states(lookups))
		})
	}
}

func (r *recorder) Mode() valkey.ClientMode { return r.mode }

func (r *recorder) DoMulti(ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult {
	names, slots := make([]string, len(multi)), make([]uint16, len(multi))

	for i := range multi {
		names[i], slots[i] = multi[i].Commands()[0], multi[i].Slot()
	}

	r.mu.Lock()
	r.names, r.slots = append(r.names, strings.Join(names, " ")), append(r.slots, slots)
	r.mu.Unlock()

	return r.Client.DoMulti(ctx, multi...)
}

func TestNewSendsOneTransactionForEachSlot(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		mode       valkey.ClientMode
		lookups    []segment.Lookup
		wantCalls  []string
		wantStates []segment.State
	}{
		{
			name:       "standalone, one set: one DoMulti",
			mode:       valkey.ClientModeStandalone,
			lookups:    []segment.Lookup{lk(segBeta, idAlice)},
			wantCalls:  []string{txNames},
			wantStates: []segment.State{segment.Member},
		},
		{
			name:       "standalone, two sets and a key: one DoMulti, one transaction for all",
			mode:       valkey.ClientModeStandalone,
			lookups:    []segment.Lookup{lk(segBeta, idAlice), lk(segGhost, idAlice), lk(segFlags, idAlice)},
			wantCalls:  []string{"MULTI EXISTS SMISMEMBER EXISTS SMISMEMBER EXISTS EXEC"},
			wantStates: []segment.State{segment.Member, segment.Unknown, segment.Member},
		},
		{
			name:       "cluster, two sets and a key: a transaction for each slot, the key plain",
			mode:       valkey.ClientModeCluster,
			lookups:    []segment.Lookup{lk(segBeta, idAlice), lk(segGhost, idAlice), lk(segFlags, idAlice)},
			wantCalls:  []string{"EXISTS", txNames, txNames},
			wantStates: []segment.State{segment.Member, segment.Unknown, segment.Member},
		},
		{
			name:       "cluster, one set: its transaction alone",
			mode:       valkey.ClientModeCluster,
			lookups:    []segment.Lookup{lk(segBeta, "zed")},
			wantCalls:  []string{txNames},
			wantStates: []segment.State{segment.NotMember},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			srv.setKey(flagPrefix + idAlice)

			client, err := valkey.NewClient(*srv.clientOption())
			require.NoError(t, err)
			t.Cleanup(client.Close)

			rec := &recorder{Client: client, mode: tt.mode}
			prov, err := valkeysegment.New(rec, atomicOptions(nil))
			require.NoError(t, err)

			require.NoError(t, prov.Contains(context.Background(), tt.lookups))
			assert.Equal(t, tt.wantStates, states(tt.lookups))

			// the commands of a transaction on a cluster name keys of one slot
			if tt.mode == valkey.ClientModeCluster {
				for i := range rec.names {
					if !strings.HasPrefix(rec.names[i], "MULTI") {
						continue // the plain commands of member keys
					}

					inner := rec.slots[i][1 : len(rec.slots[i])-1]
					for _, slot := range inner {
						assert.Equal(t, inner[0], slot, "the commands of a transaction hash to one slot")
					}
				}
			}

			slices.Sort(rec.names)
			slices.Sort(tt.wantCalls)
			assert.Equal(t, tt.wantCalls, rec.names)
		})
	}
}

func TestProvider_Contains_MixedLayoutsAreOneTransactionOnOneRoundTrip(t *testing.T) {
	t.Parallel()

	for _, size := range []int{1, 3, 10} {
		t.Run(strconv.Itoa(size), func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			srv.setKey(flagPrefix + idAlice)

			client, err := valkey.NewClient(*srv.clientOption())
			require.NoError(t, err)
			t.Cleanup(client.Close)

			rec := &recorder{Client: client, mode: valkey.ClientModeStandalone}
			prov, err := valkeysegment.New(rec, atomicOptions(nil))
			require.NoError(t, err)

			segs := []string{segBeta, segFlags, segGhost}
			lookups := make([]segment.Lookup, size)

			for i := range lookups {
				lookups[i] = lk(segs[i%len(segs)], idAlice)
			}

			require.NoError(t, prov.Contains(context.Background(), lookups))

			require.Len(t, rec.names, 1, "one DoMulti")
			assert.True(t, strings.HasPrefix(rec.names[0], "MULTI "), rec.names[0])
			assert.True(t, strings.HasSuffix(rec.names[0], " EXEC"), rec.names[0])
			assert.Equal(t, 1, strings.Count(rec.names[0], "MULTI"), "one MULTI")
			assert.Equal(t, 1, strings.Count(rec.names[0], "EXEC"), "one EXEC")
		})
	}
}

func TestDialDefaultsAtomicByReplicaReads(t *testing.T) {
	t.Parallel()

	tests := []struct {
		atomic    *bool
		name      string
		replicas  bool
		wantMulti int
		wantLogs  int
	}{
		{name: "no replica reads: on", wantMulti: 1},
		{name: "replica reads, not set: off, with one INFO line", replicas: true, wantLogs: 1},
		{name: "replica reads, explicit on: on", replicas: true, atomic: new(true), wantMulti: 1},
		{name: "replica reads, explicit off: off, no line", replicas: true, atomic: new(false)},
		{name: "no replica reads, explicit off: off", atomic: new(false)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			opt := srv.clientOption()

			if tt.replicas {
				opt.SendToReplicas = func(valkey.Completed) bool { return false }
			}

			var logs bytes.Buffer

			opts := atomicOptions(nil)
			opts.Atomic = tt.atomic
			opts.Logger = slog.New(slog.NewTextHandler(&logs, nil))

			prov, err := valkeysegment.Dial(opt, opts)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, prov.Shutdown(context.Background())) })

			lookups := []segment.Lookup{lk(segBeta, idAlice)}

			require.NoError(t, prov.Contains(context.Background(), lookups))
			assert.Equal(t, []segment.State{segment.Member}, states(lookups))
			assert.Equal(t, tt.wantMulti, srv.count("multi"), "MULTI")
			assert.Equal(t, tt.wantLogs, strings.Count(logs.String(), "atomic existence check is off"))
		})
	}
}

func (*gateClient) Mode() valkey.ClientMode { return valkey.ClientModeCluster }

func (g *gateClient) DoMulti(ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult {
	now := g.inflight.Add(1)
	g.calls.Add(1)

	for {
		old := g.peak.Load()
		if now <= old || g.peak.CompareAndSwap(old, now) {
			break
		}
	}

	g.held.Add(1)

	if now >= valkeysegment.MaxClusterConcurrency {
		g.once.Do(func() { close(g.reached) })
	}

	<-g.release
	g.inflight.Add(-1)

	return g.Client.DoMulti(ctx, multi...)
}

// open lets the held calls go. It is safe to call more than once.
func (g *gateClient) open() { g.openOnce.Do(func() { close(g.release) }) }

func TestMaxClusterConcurrency(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		sets      int
		keys      int
		wantPeak  int32
		wantCalls int32
	}{
		{name: "more sets than the bound", sets: 3 * valkeysegment.MaxClusterConcurrency,
			wantPeak: valkeysegment.MaxClusterConcurrency, wantCalls: 3 * valkeysegment.MaxClusterConcurrency},
		{name: "fewer sets than the bound", sets: 3, wantPeak: 3, wantCalls: 3},
		{name: "member keys are one plain DoMulti beside the sets", sets: 3, keys: 40, wantPeak: 4, wantCalls: 4},
		{name: "member keys alone are one DoMulti", keys: 1000, wantPeak: 1, wantCalls: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)

			client, err := valkey.NewClient(*srv.clientOption())
			require.NoError(t, err)
			t.Cleanup(client.Close)

			gate := &gateClient{Client: client, reached: make(chan struct{}), release: make(chan struct{})}
			t.Cleanup(gate.open)

			opts := atomicOptions(nil)
			opts.Timeout = time.Minute
			opts.Segments = map[string]valkeysegment.SegmentOptions{}
			lookups := make([]segment.Lookup, tt.sets, tt.sets+tt.keys)

			for i := range lookups {
				name := "set" + strconv.Itoa(i)
				opts.Segments[name] = valkeysegment.SegmentOptions{}
				lookups[i] = lk(name, idAlice)
			}

			for i := range tt.keys {
				lookups = append(lookups, lk(segFlags, "id"+strconv.Itoa(i)))
			}

			opts.Segments[segFlags] = valkeysegment.SegmentOptions{Layout: valkeysegment.LayoutKeys, Key: flagPrefix}

			prov, err := valkeysegment.New(gate, opts)
			require.NoError(t, err)

			done := make(chan error, 1)

			go func() { done <- prov.Contains(context.Background(), lookups) }()

			if tt.sets+min(tt.keys, 1) >= valkeysegment.MaxClusterConcurrency {
				select {
				case <-gate.reached:
				case <-time.After(closeBound):
					require.Fail(t, "the calls did not reach the bound")
				}
			} else {
				require.Eventually(
					t,
					func() bool { return gate.held.Load() == tt.wantPeak },
					closeBound,
					time.Millisecond,
					"every set is in flight at once",
				)
			}

			// the bound holds while the first calls are held: no call beyond it has started
			assert.Equal(t, tt.wantPeak, gate.peak.Load())

			gate.open()

			select {
			case callErr := <-done:
				require.NoError(t, callErr)
			case <-time.After(closeBound):
				require.Fail(t, "the call did not end")
			}

			assert.Equal(t, tt.wantPeak, gate.peak.Load(), "peak concurrency")
			assert.Equal(t, tt.wantCalls, gate.calls.Load(), "one DoMulti for each set, and one for the member keys")
		})
	}
}

func newCloseClient(hang bool) *closeClient {
	c := &closeClient{started: make(chan struct{}), done: make(chan struct{})}
	if hang {
		c.hold = make(chan struct{})
	}

	return c
}

func (*closeClient) Mode() valkey.ClientMode { return valkey.ClientModeStandalone }

func (c *closeClient) Close() {
	if c.closes.Add(1) == 1 {
		close(c.started)
	}

	if c.hold != nil {
		<-c.hold
	}

	if c.closes.Load() == 1 {
		close(c.done)
	}
}

// release lets a held Close end. It is safe to call more than once.
func (c *closeClient) release() {
	if c.hold != nil {
		c.once.Do(func() { close(c.hold) })
	}
}

func (*closeClient) wait(tb testing.TB, ch <-chan struct{}, what string) {
	tb.Helper()

	select {
	case <-ch:
	case <-time.After(closeBound):
		require.Fail(tb, "timed out waiting for "+what)
	}
}

func TestNewOwning(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr    error
		name       string
		hang       bool
		endedCtx   bool
		wantCloses int32
	}{
		{name: "a prompt close ends Shutdown without an error", wantCloses: 1},
		{
			name: "a hung close does not hold Shutdown past its deadline", hang: true, endedCtx: true,
			wantErr: context.Canceled, wantCloses: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newCloseClient(tt.hang)
			t.Cleanup(client.release) // a failed case never leaves the close held

			prov, err := valkeysegment.NewOwning(
				client,
				&valkeysegment.Options{
					Segments: nil,
					Observer: nil,
					Atomic:   nil,
					Logger:   nil,
					Tracing: tracing.Providers{
						TracerProvider: nil,
						MeterProvider:  nil,
						Propagator:     nil,
					},
					Now:              nil,
					Reconnects:       nil,
					KeyPrefix:        "",
					MissingKey:       "",
					Pipelining:       "",
					MaxIDBytes:       0,
					Timeout:          0,
					BlockingPipeline: 0,
					ConnWriteTimeout: 0,
					ConnectTimeout:   0,
					Retry:            false,
				},
			)
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			if tt.endedCtx {
				cancel()
			}

			err = prov.Shutdown(ctx)
			if tt.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tt.wantErr)
			}

			client.wait(t, client.started, "the close to start")

			if tt.hang {
				select {
				case <-client.done:
					require.Fail(t, "the close ended before it was released")
				default:
				}

				client.release() // the late close ends in the background
			}

			client.wait(t, client.done, "the close to end")
			assert.Equal(t, tt.wantCloses, client.closes.Load())

			// a second Shutdown and a Close close nothing again
			require.NoError(t, prov.Shutdown(context.Background()))
			prov.Close()
			assert.Equal(t, tt.wantCloses, client.closes.Load())
		})
	}
}

func TestNewOwningRejects(t *testing.T) {
	t.Parallel()

	tests := []struct {
		client  valkeysegment.OwnedClient
		wantErr error
		opts    *valkeysegment.Options
		name    string
	}{
		{
			name: "a nil client",
			opts: &valkeysegment.Options{
				Segments: nil,
				Observer: nil,
				Atomic:   nil,
				Logger:   nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				MissingKey:       "",
				Pipelining:       "",
				MaxIDBytes:       0,
				Timeout:          0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			},
			wantErr: valkeysegment.ErrNilClient,
		},
		{
			name:   "invalid options",
			client: newCloseClient(false),
			opts: &valkeysegment.Options{
				Timeout:  -1,
				Segments: nil,
				Observer: nil,
				Atomic:   nil,
				Logger:   nil,
				Tracing: tracing.Providers{
					TracerProvider: nil,
					MeterProvider:  nil,
					Propagator:     nil,
				},
				Now:              nil,
				Reconnects:       nil,
				KeyPrefix:        "",
				MissingKey:       "",
				Pipelining:       "",
				MaxIDBytes:       0,
				BlockingPipeline: 0,
				ConnWriteTimeout: 0,
				ConnectTimeout:   0,
				Retry:            false,
			},
			wantErr: valkeysegment.ErrInvalidOptions,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			prov, err := valkeysegment.NewOwning(tt.client, tt.opts)

			require.ErrorIs(t, err, tt.wantErr)
			assert.Nil(t, prov)
		})
	}
}

func TestDefaultConnWriteTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		call time.Duration
		want time.Duration
	}{
		{name: "zero is the default call timeout, at the floor", call: 0, want: time.Second},
		{name: "a short call timeout is at the floor", call: 50 * time.Millisecond, want: time.Second},
		{name: "ten call timeouts", call: 500 * time.Millisecond, want: 5 * time.Second},
		{name: "capped", call: time.Hour, want: valkeysegment.MaxConnWriteTimeout},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, valkeysegment.DefaultConnWriteTimeout(tt.call))
		})
	}
}

func TestOptionsConnWriteTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		timeout time.Duration
	}{
		{name: "unset", timeout: 0},
		{name: "a comfortable value", timeout: 2 * time.Second},
		{name: "the upper bound", timeout: valkeysegment.MaxConnWriteTimeout},
		{name: "the lower bound", timeout: valkeysegment.MinConnWriteTimeout},
		{
			name: "just below the lower bound", timeout: valkeysegment.MinConnWriteTimeout - 1,
			wantErr: valkeysegment.ErrInvalidOptions,
		},
		{name: "far below the lower bound", timeout: time.Millisecond, wantErr: valkeysegment.ErrInvalidOptions},
		{name: "negative", timeout: -time.Second, wantErr: valkeysegment.ErrInvalidOptions},
		{name: "above the upper bound", timeout: 2 * time.Minute, wantErr: valkeysegment.ErrInvalidOptions},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			opts := atomicOptions(nil)
			opts.ConnWriteTimeout = tt.timeout

			prov, err := valkeysegment.Dial(srv.clientOption(), opts)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, prov)

				return
			}

			require.NoError(t, err)
			require.NoError(t, prov.Shutdown(context.Background()))
		})
	}
}

// The bounds are checked by the options, before any connection: the dialer of the rows refuses every connection, so
// an accepted value ends in ErrUnavailable (the store cannot be reached) and a rejected one in ErrInvalidOptions.
// A connection that is made with a 10 ms timeout can fail to open on a loaded machine, and that says nothing about
// whether the value is accepted.
func TestDialConnWriteTimeoutBounds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		timeout time.Duration
	}{
		{name: "the lower bound", timeout: valkeysegment.MinConnWriteTimeout, wantErr: valkeysegment.ErrUnavailable},
		{name: "the upper bound", timeout: valkeysegment.MaxConnWriteTimeout, wantErr: valkeysegment.ErrUnavailable},
		{
			name: "just below the lower bound", timeout: valkeysegment.MinConnWriteTimeout - 1,
			wantErr: valkeysegment.ErrInvalidOptions,
		},
		{
			name: "just above the upper bound", timeout: valkeysegment.MaxConnWriteTimeout + 1,
			wantErr: valkeysegment.ErrInvalidOptions,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			prov, err := valkeysegment.Dial(&valkey.ClientOption{
				InitAddress: []string{"127.0.0.1:1"},
				DialCtxFn: func(context.Context, string, *net.Dialer, *tls.Config) (net.Conn, error) {
					return nil, errRefusedDial
				},
			},
				&valkeysegment.Options{ConnWriteTimeout: tt.timeout,
					Segments: nil,
					Observer: nil,
					Atomic:   nil,
					Logger:   nil,
					Tracing: tracing.Providers{
						TracerProvider: nil,
						MeterProvider:  nil,
						Propagator:     nil,
					},
					Now:              nil,
					Reconnects:       nil,
					KeyPrefix:        "",
					MissingKey:       "",
					Pipelining:       "",
					MaxIDBytes:       0,
					Timeout:          0,
					BlockingPipeline: 0,
					ConnectTimeout:   0,
					Retry:            false})

			require.ErrorIs(t, err, tt.wantErr)
			assert.Nil(t, prov)
		})
	}
}

func (c *slowLink) SetDeadline(deadline time.Time) error {
	if deadline.IsZero() {
		c.budget.Store(0)
	} else {
		c.budget.Store(int64(time.Until(deadline)))
	}

	err := c.Conn.SetDeadline(deadline)
	if err != nil {
		return fmt.Errorf("set deadline: %w", err)
	}

	return nil
}

func (c *slowLink) Read(buf []byte) (int, error) {
	if budget := c.budget.Load(); budget != 0 && time.Duration(budget) < c.latency {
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

// ConnWriteTimeout bounds each command of the handshake too (valkey-go has no separate handshake timeout), so the
// lowest value that the options accept must carry a handshake whose replies take ordinaryLatency. The last row is the
// control: a client option below the bound (it is not checked) fails that same handshake, so the link does delay
// the replies past the deadline that valkey-go sets.
func TestDialHandshakeUnderConnWriteTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr       error
		name          string
		optionTimeout time.Duration // ClientOption.ConnWriteTimeout, not validated
		timeout       time.Duration // Options.ConnWriteTimeout, validated
		latency       time.Duration
	}{
		{
			name: "the lower bound on an ordinary link", timeout: valkeysegment.MinConnWriteTimeout,
			latency: ordinaryLatency,
		},
		{
			name: "the default on an ordinary link", latency: ordinaryLatency,
		},
		{
			name: "control: a client option under the bound on that link", optionTimeout: 10 * time.Millisecond,
			latency: ordinaryLatency, wantErr: valkeysegment.ErrUnavailable,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			clientOpt := srv.clientOption()
			clientOpt.ConnWriteTimeout = tt.optionTimeout
			dial := clientOpt.DialCtxFn
			clientOpt.DialCtxFn = func(ctx context.Context, addr string, d *net.Dialer, cfg *tls.Config) (net.Conn, error) {
				conn, err := dial(ctx, addr, d, cfg)
				if err != nil {
					return nil, err
				}

				return &slowLink{Conn: conn, latency: tt.latency}, nil
			}

			opts := atomicOptions(nil)
			opts.ConnWriteTimeout = tt.timeout

			prov, err := valkeysegment.Dial(clientOpt, opts)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, prov)

				return
			}

			require.NoError(t, err)
			require.NoError(t, prov.Shutdown(context.Background()))
		})
	}
}

func TestNew(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantCloses int32
	}{
		{name: "the caller owns the client: Shutdown and Close do not close it", wantCloses: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client := newCloseClient(false)
			prov, err := valkeysegment.New(
				client,
				&valkeysegment.Options{
					Segments: nil,
					Observer: nil,
					Atomic:   nil,
					Logger:   nil,
					Tracing: tracing.Providers{
						TracerProvider: nil,
						MeterProvider:  nil,
						Propagator:     nil,
					},
					Now:              nil,
					Reconnects:       nil,
					KeyPrefix:        "",
					MissingKey:       "",
					Pipelining:       "",
					MaxIDBytes:       0,
					Timeout:          0,
					BlockingPipeline: 0,
					ConnWriteTimeout: 0,
					ConnectTimeout:   0,
					Retry:            false,
				},
			)
			require.NoError(t, err)

			require.NoError(t, prov.Shutdown(context.Background()))
			prov.Close()
			assert.Equal(t, tt.wantCloses, client.closes.Load())
		})
	}
}

func (c *gatedDeadline) SetDeadline(deadline time.Time) error {
	if !c.armed.Load() {
		deadline = time.Time{}
	}

	err := c.Conn.SetDeadline(deadline)
	if err != nil {
		return fmt.Errorf("set deadline: %w", err)
	}

	return nil
}

func TestClientOptionConnWriteTimeoutEndsASilentPeer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		timeout   time.Duration
		wantClass valkeysegment.Class
	}{
		{name: "the client option ends the call long before the call timeout", timeout: 50 * time.Millisecond,
			wantClass: valkeysegment.ClassTimeout},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			entered := srv.Hang() // the server answers the handshake and then says nothing

			opts := atomicOptions(nil)
			opts.Timeout = time.Minute // the default of the option is tied to it: a minute, never 50ms
			// the options refuse a value under the handshake bound, a client option is not checked
			clientOpt := srv.clientOption()
			clientOpt.ConnWriteTimeout = tt.timeout

			// the deadline of the client option is held back until Dial has returned: the handshake of a loaded runner
			// can take longer than it, and this test is about the call that comes after
			var armed atomic.Bool

			dial := clientOpt.DialCtxFn
			clientOpt.DialCtxFn = func(ctx context.Context, addr string, d *net.Dialer, cfg *tls.Config) (net.Conn, error) {
				conn, err := dial(ctx, addr, d, cfg)
				if err != nil {
					return nil, err
				}

				return &gatedDeadline{Conn: conn, armed: &armed}, nil
			}

			prov, dialErr := valkeysegment.Dial(clientOpt, opts)
			require.NoError(t, dialErr)
			armed.Store(true)
			t.Cleanup(func() {
				srv.Release()

				ctx, cancel := context.WithTimeout(context.Background(), closeBound)
				defer cancel()

				assert.NoError(t, prov.Shutdown(ctx))
			})

			errs := make(chan error, 1)

			go func() {
				errs <- prov.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)})
			}()

			select {
			case <-entered:
			case <-time.After(closeBound):
				require.Fail(t, "the server did not get the command")
			}

			select {
			case err := <-errs:
				var lookupErr *valkeysegment.LookupError

				require.ErrorAs(t, err, &lookupErr)
				assert.Equal(t, tt.wantClass, lookupErr.Class)
			case <-time.After(closeBound):
				require.Fail(t, "the connection deadline did not end the call: ConnWriteTimeout was ignored")
			}
		})
	}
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

// inflight runs a call, waits until the server holds its command, runs after, and returns the error of the call.
func inflight(ctx context.Context, t *testing.T, prov *valkeysegment.Provider, srv *stubServer, after func()) error {
	t.Helper()

	entered := srv.Hang()
	errs := make(chan error, 1)

	go func() { errs <- prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)}) }()

	select {
	case <-entered:
	case err := <-errs:
		require.Fail(t, "the call ended before the server got the command", "%v", err)
	case <-time.After(callTimeout):
		require.Fail(t, "the server did not get the command")
	}

	after()

	return <-errs
}

// What each way a call can end reports, the same table as in redissegment: a deadline that passed is a timeout (the
// store was too slow, a failure of the store); a call that its caller left (cancelled, or the provider was shut down)
// is a cancel, which is neither a timeout nor a failure of the store.
func TestCallEndings(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call         func(t *testing.T, prov *valkeysegment.Provider, srv *stubServer) error
		name         string
		wantHealth   string
		timeout      time.Duration
		wantClass    valkeysegment.Class
		wantDeadline bool
		wantTimeouts uint64
		wantCanceled uint64
	}{
		{
			name: "the deadline of the call passed", timeout: time.Nanosecond,
			call: func(t *testing.T, prov *valkeysegment.Provider, srv *stubServer) error {
				t.Helper()

				srv.Hang()

				return prov.Contains(context.Background(), []segment.Lookup{lk(segBeta, idAlice)})
			},
			wantClass: valkeysegment.ClassTimeout, wantHealth: healthTimeout, wantTimeouts: 1,
		},
		{
			name: "the caller cancelled before the call", timeout: time.Hour,
			call: func(t *testing.T, prov *valkeysegment.Provider, _ *stubServer) error {
				t.Helper()

				ctx, cancel := context.WithCancel(context.Background())
				cancel()

				return prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)})
			},
			wantClass: valkeysegment.ClassCanceled, wantCanceled: 1,
		},
		{
			name: "the deadline of the caller had passed before the call", timeout: time.Hour,
			call: func(t *testing.T, prov *valkeysegment.Provider, _ *stubServer) error {
				t.Helper()

				ctx, expire := newExpiring()
				expire()

				return prov.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)})
			},
			wantClass: valkeysegment.ClassCanceled, wantDeadline: true, wantCanceled: 1,
		},
		{
			name: "the caller cancelled during the call", timeout: time.Hour,
			call: func(t *testing.T, prov *valkeysegment.Provider, srv *stubServer) error {
				t.Helper()

				ctx, cancel := context.WithCancel(context.Background())

				return inflight(ctx, t, prov, srv, cancel)
			},
			wantClass: valkeysegment.ClassCanceled, wantCanceled: 1,
		},
		{
			name: "the deadline of the caller passed during the call", timeout: time.Hour,
			call: func(t *testing.T, prov *valkeysegment.Provider, srv *stubServer) error {
				t.Helper()

				ctx, expire := newExpiring()

				return inflight(ctx, t, prov, srv, expire)
			},
			wantClass: valkeysegment.ClassCanceled, wantDeadline: true, wantCanceled: 1,
		},
		{
			name: "the provider was shut down during the call", timeout: time.Hour,
			call: func(t *testing.T, prov *valkeysegment.Provider, srv *stubServer) error {
				t.Helper()

				return inflight(context.Background(), t, prov, srv, func() {
					expired, cancel := context.WithCancel(context.Background())
					cancel()

					require.ErrorIs(t, prov.Shutdown(expired), context.Canceled)
				})
			},
			wantClass: valkeysegment.ClassCanceled, wantCanceled: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			counters := &valkeysegment.Counters{}
			srv := loaded(t)
			opts := baseOptions(counters)
			opts.Pipelining = valkeysegment.PipeliningAlways
			opts.Timeout = tt.timeout
			prov := newProvider(t, srv, opts)

			err := tt.call(t, prov, srv)

			var lookupErr *valkeysegment.LookupError

			require.ErrorAs(t, err, &lookupErr)
			assert.Equal(t, tt.wantClass, lookupErr.Class)
			assert.Equal(
				t,
				tt.wantClass == valkeysegment.ClassCanceled && !tt.wantDeadline,
				errors.Is(err, context.Canceled),
			)
			assert.Equal(t, tt.wantClass == valkeysegment.ClassTimeout || tt.wantDeadline,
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
// healthy, after a failure of the store that failure stays what the health reports.
func TestACancelledCallLeavesTheHealth(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantHealth string
		failFirst  bool
		wantReady  bool
	}{
		{name: "after a success", wantReady: true},
		{name: "after a failure of the store", failFirst: true, wantHealth: healthUnavailable},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := loaded(t)
			prov := newProvider(t, srv, baseOptions(nil))

			if tt.failFirst {
				srv.Fail()
			}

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
