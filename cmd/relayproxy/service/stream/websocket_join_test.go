package stream_test

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
	"github.com/blackbirdworks/semaphore/notifier"
)

// genDiff is the diff of the generation with the number: it adds one flag named after it.
func genDiff(generation uint64) notifier.DiffCache {
	return swapDiff("g" + strconv.FormatUint(generation, 10))
}

// the events of the join of a socket.
const (
	opRegister      = "register"
	opRegisterKeyed = "registerKeyed"
	opActivate      = "activate"
	opBaseline      = "baseline"
	opBroadcast     = "broadcast"
)

// joinStep is one event of the join of a socket: what the handler and the change worker do, in the order of a row.
type joinStep struct {
	// op is one of the op constants.
	op string
	// generation is the snapshot of a broadcast and of a baseline.
	generation uint64
}

// The interleavings of {a generation is published and broadcast, the socket is registered, activated, given its
// baseline}: whatever the order, the socket gets every generation from its baseline on once and in order, and nothing
// older (the diff of the baseline's own generation is sent: the socket may not have it). The baseline is the
// generation that the handler read after the registration.
func TestWebsocketJoinInterleavings(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		steps []joinStep
		want  []uint64
		stale uint64
	}{
		{
			name: "the generation of the baseline is broadcast after the registration and before the baseline",
			steps: []joinStep{
				{opRegister, 0}, {opBroadcast, 5}, {opBaseline, 5}, {opBroadcast, 6},
			},
			want: []uint64{5, 6},
		},
		{
			name: "an older generation is broadcast after the registration and before the baseline",
			steps: []joinStep{
				{opRegister, 0}, {opBroadcast, 4}, {opBaseline, 5}, {opBroadcast, 6},
			},
			want: []uint64{6}, stale: 1,
		},
		{
			name: "a newer generation is broadcast after the registration and before the baseline",
			steps: []joinStep{
				{opRegister, 0}, {opBroadcast, 6}, {opBaseline, 5}, {opBroadcast, 7},
			},
			want: []uint64{6, 7},
		},
		{
			name: "three generations are broadcast before the baseline: the older one is dropped",
			steps: []joinStep{
				{opRegister, 0}, {opBroadcast, 5}, {opBroadcast, 6}, {opBroadcast, 7}, {opBaseline, 6},
			},
			want: []uint64{6, 7}, stale: 1,
		},
		{
			name: "a generation is broadcast after the baseline",
			steps: []joinStep{
				{opRegister, 0}, {opBaseline, 5}, {opBroadcast, 5}, {opBroadcast, 6},
			},
			want: []uint64{5, 6},
		},
		{
			name: "no order is known: every message is written",
			steps: []joinStep{
				{opRegister, 0}, {opBroadcast, 0}, {opBaseline, 0}, {opBroadcast, 0},
			},
			want: []uint64{0, 0},
		},
		{
			name: "a keyed socket: a generation broadcast before its activation is kept for it",
			steps: []joinStep{
				{opRegisterKeyed, 0}, {opBroadcast, 6}, {opActivate, 0}, {opBaseline, 6}, {opBroadcast, 7},
			},
			want: []uint64{6, 7},
		},
		{
			name: "a keyed socket: a generation broadcast after the activation and before the baseline is kept",
			steps: []joinStep{
				{opRegisterKeyed, 0}, {opActivate, 0}, {opBroadcast, 6}, {opBaseline, 5},
			},
			want: []uint64{6},
		},
		{
			name: "a keyed socket: the generation of the baseline is broadcast after the activation and before the baseline",
			steps: []joinStep{
				{opRegisterKeyed, 0}, {opActivate, 0}, {opBroadcast, 5}, {opBaseline, 5}, {opBroadcast, 6},
			},
			want: []uint64{5, 6},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			limiter := stream.NewLimiter()
			svc := stream.NewWebsocketService(stream.WithLimiter(limiter))
			t.Cleanup(svc.Close)

			client := dial(t)

			for _, step := range tt.steps {
				switch step.op {
				case opRegister:
					svc.RegisterAnonymous(client, "set")
				case opRegisterKeyed:
					svc.RegisterKeyed(client, "set", "key")
				case opActivate:
					require.True(t, svc.Activate(client))
				case opBaseline:
					svc.Baseline(client, step.generation)
				case opBroadcast:
					svc.BroadcastChange("set", step.generation, genDiff(step.generation))
				}
			}

			for _, generation := range tt.want {
				assert.Equal(t, string(encoded(t, genDiff(generation))), string(client.next(t)))
			}

			waitIdle(t, svc)
			assert.Equal(t, uint64(len(tt.want)), svc.Stats().Writes, "nothing else was written")
			assert.Equal(t, tt.stale, svc.Stats().Stale)
			assert.Equal(t, tt.stale, limiter.Stats().Stale[stream.TransportWebsocket])
			assert.Zero(t, svc.Stats().Pending)
		})
	}
}

// A connection that was registered writes nothing before its baseline: a broadcast waits for it, and the baseline
// that comes after decides. No writer takes a message of the generation that the baseline has.
func TestWebsocketHeldConnectionGetsNothingBeforeItsBaseline(t *testing.T) {
	t.Parallel()

	tests := []struct {
		register func(svc *stream.WebsocketServiceImpl, conn stream.WebsocketConnector)
		name     string
	}{
		{
			name: "anonymous",
			register: func(svc *stream.WebsocketServiceImpl, conn stream.WebsocketConnector) {
				svc.RegisterAnonymous(conn, "set")
			},
		},
		{
			name: "keyed",
			register: func(svc *stream.WebsocketServiceImpl, conn stream.WebsocketConnector) {
				svc.RegisterKeyed(conn, "set", "key")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			svc := stream.NewWebsocketService()
			t.Cleanup(svc.Close)

			conn := newMockConn()
			tt.register(svc, conn)

			svc.BroadcastChange("set", 5, genDiff(5))
			svc.BroadcastChange("set", 6, genDiff(6))

			stats := svc.Stats()
			assert.Zero(t, stats.Writes, "nothing is written before the baseline")
			assert.Equal(t, int64(2), stats.Pending, "the messages wait for the baseline")
			assert.Zero(t, stats.Writers, "no writer took one")

			svc.Baseline(conn, 6)
			waitIdle(t, svc)

			assert.Equal(t, int64(1), conn.writes.Load(), "only the generation of the baseline is written")
			assert.Equal(t, uint64(1), svc.Stats().Stale)
		})
	}
}

// The sockets of the hammer join in waves, each wave while the next generations are broadcast; a wave is joined before
// the queue of a socket that waits for its baseline can hold the whole queue depth.
const (
	hammerWaves   = 8
	hammerPerWave = 3
	hammerStride  = 28
	hammerSockets = hammerWaves * hammerPerWave
	hammerLast    = uint64(10 + hammerWaves*hammerStride)
)

// The hammer runs two flag sets: the even sockets join hammerSetA, the odd ones hammerSetB, and each set has its own
// frames, so a frame of one set on a socket of the other is told from a frame of its own set.
const (
	hammerSetA = "set"
	hammerSetB = "other"
)

// twoSetOf is the flag set of socket i.
func twoSetOf(i int) string {
	if i%2 == 0 {
		return hammerSetA
	}

	return hammerSetB
}

// twoSetDiff is the diff of the generation in the flag set: the flag is named after both.
func twoSetDiff(set string, generation uint64) notifier.DiffCache {
	if set == hammerSetA {
		return genDiff(generation)
	}

	return swapDiff("o" + strconv.FormatUint(generation, 10))
}

// hammer is the state of one run of the hammer: what each socket read and the generations it joined at.
type hammer struct {
	start     [hammerWaves]chan struct{}
	svc       *stream.WebsocketServiceImpl
	conns     []*liveConn
	frames    [][]string
	readErrs  []error
	baselines []uint64
	began     []uint64
	joined    [hammerWaves]sync.WaitGroup
	readers   sync.WaitGroup
	published atomic.Uint64
}

// read collects the frames of the socket, from the start: a socket that is not read fills its queue and is closed.
func (h *hammer) read(i int, lastFrame string) {
	for {
		_ = h.conns[i].client.SetReadDeadline(time.Now().Add(anonBound))

		_, data, err := h.conns[i].client.ReadMessage()
		if err != nil {
			h.readErrs[i] = err

			return
		}

		h.frames[i] = append(h.frames[i], string(data))

		if string(data) == lastFrame {
			return
		}
	}
}

// join is what the handler does: register, then read the generation that is served, then give it to the service.
func (h *hammer) join(i int) {
	<-h.start[i/hammerPerWave]

	h.began[i] = h.published.Load()

	h.svc.RegisterAnonymous(h.conns[i], twoSetOf(i))

	h.baselines[i] = h.published.Load()

	h.svc.Baseline(h.conns[i], h.baselines[i])
}

// advance publishes and broadcasts the generations, and lets a wave of sockets join while it does.
func (h *hammer) advance(tb testing.TB) {
	tb.Helper()

	for generation := uint64(1); generation < hammerLast; generation++ {
		h.published.Store(generation)

		wave, offset := -1, 0
		if generation >= 10 {
			wave, offset = int(generation-10)/hammerStride, int(generation-10)%hammerStride
		}

		if offset == 0 && wave >= 0 && wave < hammerWaves {
			close(h.start[wave])
		}

		h.svc.BroadcastChange(hammerSetA, generation, twoSetDiff(hammerSetA, generation))
		h.svc.BroadcastChange(hammerSetB, generation, twoSetDiff(hammerSetB, generation))

		if offset == hammerStride-1 && wave >= 0 && wave < hammerWaves {
			h.joined[wave].Wait()

			// what the writers took is out of the queues: no socket is more than a wave behind, so none is closed as
			// a slow client
			waitIdle(tb, h.svc)
		}
	}

	h.published.Store(hammerLast)
	h.svc.BroadcastChange(hammerSetA, hammerLast, twoSetDiff(hammerSetA, hammerLast))
	h.svc.BroadcastChange(hammerSetB, hammerLast, twoSetDiff(hammerSetB, hammerLast))
}

// Many sockets join while the generations advance. The handler publishes a generation before it broadcasts it, and a
// socket reads its baseline after its registration. Every socket then gets the generation after its baseline first,
// and every later generation in order, with no gap and no repeat: the service does not merge messages (only the
// change worker merges the changes that wait together, before the service).
func TestWebsocketJoiningWhileGenerationsAdvance(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketService()
	t.Cleanup(svc.Close)

	rig := &hammer{
		svc: svc, conns: make([]*liveConn, hammerSockets), baselines: make([]uint64, hammerSockets),
		began: make([]uint64, hammerSockets), frames: make([][]string, hammerSockets),
		readErrs: make([]error, hammerSockets),
	}

	for wave := range rig.start {
		rig.start[wave] = make(chan struct{})
	}

	for i := range rig.conns {
		rig.conns[i] = dial(t)
	}

	for i := range rig.conns {
		lastFrame := string(encoded(t, twoSetDiff(twoSetOf(i), hammerLast)))

		rig.readers.Go(func() { rig.read(i, lastFrame) })
		rig.joined[i/hammerPerWave].Go(func() { rig.join(i) })
	}

	rig.advance(t)
	rig.readers.Wait()

	for i := range rig.conns {
		require.NoError(t, rig.readErrs[i], "socket %d", i)
		assert.GreaterOrEqual(t, rig.baselines[i], rig.began[i], "socket %d", i)

		// the first frame is the generation of the baseline when its broadcast came after the registration, the
		// next one when it came before; then every generation up to the last, in order
		// a frame of the other flag set on a socket is a security defect: the frames are told by their flag names
		set := twoSetOf(i)
		first := rig.baselines[i]

		if len(rig.frames[i]) > 0 && rig.frames[i][0] != string(encoded(t, twoSetDiff(set, first))) {
			first++
		}

		want := make([]string, 0, hammerLast)
		for generation := first; generation <= hammerLast; generation++ {
			want = append(want, string(encoded(t, twoSetDiff(set, generation))))
		}

		assert.Equal(t, want, rig.frames[i], "socket %d, baseline %d", i, rig.baselines[i])
	}

	waitIdle(t, svc)
}

// A held connection has the queue of every client: when a burst of WebsocketQueueDepth swaps comes before its
// baseline, it is closed like a slow client, and counted.
func TestWebsocketHeldConnectionWithAFullQueueIsClosed(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketService()
	t.Cleanup(svc.Close)

	conn := newMockConn()
	svc.RegisterAnonymous(conn, "set")

	for generation := uint64(1); generation <= stream.WebsocketQueueDepth+1; generation++ {
		svc.BroadcastChange("set", generation, genDiff(generation))
	}

	awaitSignal(t, conn.closedSignal, "the connection with a full queue was not closed")
	assert.Equal(t, uint64(1), svc.Stats().QueueFull)
	assert.Zero(t, svc.Stats().Writes, "nothing was written to it")
}

// WaitForCleanup returns an error while the service is open and nil once it is closed.
func TestWebsocketWaitForCleanup(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketService()

	require.Error(t, svc.WaitForCleanup(time.Nanosecond), "the service is open")

	svc.Close()

	require.NoError(t, svc.WaitForCleanup(anonBound))
}

// The messages that are older than the baseline leave the queue of a held connection when the baseline comes: they do
// not count toward its slots, and no writer is needed to drop them.
func TestWebsocketBaselineDropsTheOlderMessagesAtOnce(t *testing.T) {
	t.Parallel()

	svc := stream.NewWebsocketService()
	t.Cleanup(svc.Close)

	conn := newMockConn()
	svc.RegisterAnonymous(conn, "set")

	const older = stream.WebsocketQueueDepth

	for generation := uint64(1); generation <= older; generation++ {
		svc.BroadcastChange("set", generation, genDiff(generation))
	}

	require.Equal(t, int64(older), svc.Stats().Pending, "the ring is full of messages that wait for the baseline")

	svc.Baseline(conn, 100)

	// no writer was needed: the older messages left the ring inside the call
	stats := svc.Stats()
	assert.Zero(t, stats.Pending)
	assert.Zero(t, stats.Writers, "no writer started")
	assert.Equal(t, uint64(older), stats.Stale, "the older messages are counted as stale")
	assert.Zero(t, stats.QueueFull)
	assert.Zero(t, conn.writes.Load())
}
