package valkeysegment_test

import (
	"context"
	"errors"
	"iter"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/snapshot"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// scanPageOfStub is the members of a page of SSCAN of the stubs of these tests.
const (
	scanPageOfStub = 2
	replyMoved     = "MOVED"
)

// midScan is the source of a provider that runs move once, after the first page of the first scan.
type midScan struct {
	*valkeysegment.Provider

	move  func()
	after int // the members of the first page
}

// dialingClient is a client whose routed SSCAN waits, whatever its context, as one does while another call opens the
// shared connection.
type dialingClient struct {
	valkey.Client

	entered chan struct{}
	release chan struct{}
}

func (m *midScan) Members(ctx context.Context, name string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		read := 0

		for id, err := range m.Provider.Members(ctx, name) {
			if !yield(id, err) {
				return
			}

			read++
			if read == m.after && m.move != nil {
				move := m.move
				m.move = nil

				move()
			}
		}
	}
}

func (c *dialingClient) DoMulti(ctx context.Context, multi ...valkey.Completed) []valkey.ValkeyResult {
	if strings.EqualFold(multi[0].Commands()[0], nameSScan) {
		c.entered <- struct{}{}

		<-c.release
	}

	return c.Client.DoMulti(ctx, multi...)
}

// otherServer gives the set of key the order of another server: its cursors skip other members.
func (s *stubServer) otherServer(key string, ids []string) {
	s.setMembers(key, ids...)

	s.mu.Lock()
	defer s.mu.Unlock()

	backwards := slices.Clone(ids)
	slices.Reverse(backwards)
	s.sorted[key] = backwards
	s.pageSize = scanPageOfStub
}

// handOver moves the slot from old to next: next is the primary that CLUSTER SLOTS names, and old redirects every
// command of a key to it.
func handOver(t *testing.T, old, next *stubServer) {
	t.Helper()

	serveCluster(t, next, old)
	old.answerOnly("", "-"+replyMoved+" 0 "+next.addr()+"\r\n")
}

// dropConnections closes every connection that is open to the server.
func (s *stubServer) dropConnections(t *testing.T) {
	t.Helper()

	s.mu.Lock()
	defer s.mu.Unlock()

	for conn := range s.conns {
		assert.NoError(t, conn.Close())
	}
}

// TestHolder_Refresh_ScanMovesToAnotherServer pins that a snapshot holds every member of the set when the scan moves
// to another server between two pages: the cursor of the first server means nothing to the second.
func TestHolder_Refresh_ScanMovesToAnotherServer(t *testing.T) {
	t.Parallel()

	ids := []string{"a", "b", "c", "d", "e", "f"}
	seeded := func(t *testing.T) *stubServer {
		t.Helper()

		srv := newStubServer(t)
		srv.setMembers(snapSetKey, ids...)
		srv.pageSize = scanPageOfStub

		return srv
	}

	tests := []struct {
		// start returns the server that the client dials and what happens between two pages.
		start       func(t *testing.T) (*stubServer, func())
		name        string
		wantMembers []string
		retry       bool
		eventually  bool // the client may need a later pass
		oneConn     bool // the pool has one connection, and every command takes its connection from the pool
	}{
		{
			name: "the connection is replaced and the client opens another one",
			start: func(t *testing.T) (*stubServer, func()) {
				t.Helper()

				srv := seeded(t)

				return srv, func() {
					srv.otherServer(snapSetKey, ids)
					srv.dropConnections(t)
				}
			},
			retry:       true,
			eventually:  true,
			wantMembers: ids,
		},
		{
			name: "the slot is handed over and the old primary redirects",
			start: func(t *testing.T) (*stubServer, func()) {
				t.Helper()

				old, next := seeded(t), seeded(t)
				next.otherServer(snapSetKey, ids)
				serveCluster(t, old, next)

				return old, func() { handOver(t, old, next) }
			},
			wantMembers: ids,
		},
		{
			name: "the slot is handed over and the pool has one connection",
			start: func(t *testing.T) (*stubServer, func()) {
				t.Helper()

				old, next := seeded(t), seeded(t)
				next.otherServer(snapSetKey, ids)
				serveCluster(t, old, next)

				return old, func() { handOver(t, old, next) }
			},
			oneConn:     true,
			wantMembers: ids,
		},
		{
			name: "the slot was handed over before the scan and the first page is redirected",
			start: func(t *testing.T) (*stubServer, func()) {
				t.Helper()

				old, next := seeded(t), seeded(t)
				serveCluster(t, old, next)
				old.answerOnly("", "-"+replyMoved+" 0 "+next.addr()+"\r\n")

				return old, func() {}
			},
			wantMembers: ids,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv, move := tt.start(t)

			opt := srv.clientOption()
			opts := &valkeysegment.Options{
				Segments: map[string]valkeysegment.SegmentOptions{snapAlpha: {Key: snapSetKey}},
				Retry:    tt.retry,
			}

			if tt.oneConn {
				opt.BlockingPoolSize, opts.BlockingPipeline = 1, 1
			}

			prov, err := valkeysegment.Dial(opt, opts)
			require.NoError(t, err)
			t.Cleanup(prov.Close)

			holder, err := snapshot.New(
				snapAlpha,
				&midScan{Provider: prov, move: move, after: scanPageOfStub},
				snapshot.Options{},
			)
			require.NoError(t, err)

			if tt.eventually {
				// a pass may fail while the client opens another connection: a later one has to do it, with no change of
				// the version
				require.EventuallyWithT(t, func(c *assert.CollectT) {
					assert.NoError(c, holder.Refresh(context.Background()))
				}, shutdownBound, time.Millisecond)
			} else {
				ctx, cancel := context.WithTimeout(context.Background(), shutdownBound)
				defer cancel()

				require.NoError(t, holder.Refresh(ctx), "the pass that meets the redirect completes")
			}

			set, _ := holder.Held()
			require.NotNil(t, set)
			assert.Equal(t, segment.NewMemberSet(tt.wantMembers).Len(), set.Len())
			assert.ElementsMatch(t, tt.wantMembers, slices.Collect(set.All()))
		})
	}
}

// TestProvider_Members_ProbeOutlastsContext pins that a redirected scan ends with its context, also while the command
// that asks for the new owner of the slot does not.
func TestProvider_Members_ProbeOutlastsContext(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		wantErr []error
	}{
		{name: "the scan ends while the probe waits", wantErr: []error{context.Canceled, segment.ErrScanInterrupted}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newStubServer(t)
			srv.setMembers(snapSetKey, idAlice)
			srv.answerOnly(nameSScan, "-"+replyMoved+" 0 127.0.0.1:1\r\n")

			client, err := valkey.NewClient(*srv.clientOption())
			require.NoError(t, err)
			t.Cleanup(client.Close)

			slow := &dialingClient{Client: client, entered: make(chan struct{}, 1), release: make(chan struct{})}

			t.Cleanup(func() { close(slow.release) })

			prov, err := valkeysegment.New(slow, &valkeysegment.Options{
				Segments: map[string]valkeysegment.SegmentOptions{snapAlpha: {Key: snapSetKey}},
			})
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			failed := make(chan error, 1)

			go func() {
				for _, readErr := range prov.Members(ctx, snapAlpha) {
					failed <- readErr
				}
			}()

			<-slow.entered
			cancel()

			select {
			case got := <-failed:
				for _, want := range tt.wantErr {
					require.ErrorIs(t, got, want)
				}
			case <-time.After(shutdownBound):
				require.FailNow(t, "the scan waits for the probe past the end of its context")
			}
		})
	}
}

// TestHolder_Refresh_ScanThatCannotFinish pins the bound of the restarts of one pass and that the last good set stays.
func TestHolder_Refresh_ScanThatCannotFinish(t *testing.T) {
	t.Parallel()

	ids := []string{"a", "b", "c", "d"}

	tests := []struct {
		name            string
		reply           string // of every SSCAN after the first good load
		wantInterrupted bool
		wantScans       int // SSCAN commands of the failed pass
	}{
		{
			name: replyMoved, reply: "-" + replyMoved + " 0 127.0.0.1:1\r\n",
			// each redirected read is followed by the one that asks for the new owner of the slot
			wantInterrupted: true, wantScans: 2 * (1 + segment.MaxScanRestarts),
		},
		{
			name: "ASK", reply: "-ASK 0 127.0.0.1:1\r\n",
			wantInterrupted: true, wantScans: 1 + segment.MaxScanRestarts,
		},
		{name: "another error of the first page", reply: "-ERR boom\r\n", wantScans: 1},
		{name: "a key of another kind", reply: replyWrongType, wantScans: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newStubServer(t)
			srv.setMembers(snapSetKey, ids...)

			prov, err := valkeysegment.Dial(srv.clientOption(), &valkeysegment.Options{
				Segments: map[string]valkeysegment.SegmentOptions{snapAlpha: {Key: snapSetKey}},
			})
			require.NoError(t, err)
			t.Cleanup(prov.Close)

			holder, err := snapshot.New(snapAlpha, prov, snapshot.Options{})
			require.NoError(t, err)
			require.NoError(t, holder.Refresh(context.Background()))

			srv.answerOnly(nameSScan, tt.reply)
			before := srv.count("sscan")

			err = holder.Refresh(context.Background())
			require.Error(t, err)
			assert.Equal(t, tt.wantInterrupted, errors.Is(err, segment.ErrScanInterrupted))
			assert.Equal(t, tt.wantScans, srv.count("sscan")-before)

			set, _ := holder.Held()
			require.NotNil(t, set)
			assert.ElementsMatch(t, ids, slices.Collect(set.All()), "the last good set stays")

			srv.answerOnly("", "")
			require.NoError(t, holder.Refresh(context.Background()), "the next pass reads with no change of anything")
		})
	}
}

// TestProvider_Members_ClientPanics pins that a panic of the client on a goroutine of a scan is logged and fails the
// pass: the process lives, the last good set stays and no dedicated connection is kept.
func TestProvider_Members_ClientPanics(t *testing.T) {
	t.Parallel()

	ids := []string{"a", "b", "c", "d"}

	tests := []struct {
		name     string
		arm      func(srv *stubServer, client *fakeClient)
		wantWork string // of the record of the panic
		wantErr  []error
	}{
		{
			name: "the probe for the new owner of the slot",
			arm: func(srv *stubServer, client *fakeClient) {
				srv.answerOnly(nameSScan, "-"+replyMoved+" 0 127.0.0.1:1\r\n")

				client.panics = true // the probe is the one command that the client routes itself
			},
			wantWork: `work="valkey segment slot probe"`,
			wantErr:  []error{panicguard.ErrPanic, segment.ErrScanInterrupted},
		},
		{
			name:     "the take of the dedicated connection",
			arm:      func(_ *stubServer, client *fakeClient) { client.panicD = true },
			wantWork: `work="valkey segment scan connection"`,
			wantErr:  []error{panicguard.ErrPanic},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newStubServer(t)
			srv.setMembers(snapSetKey, ids...)

			opt := srv.clientOption()
			opt.BlockingPoolSize = 1 // a connection that is not given back blocks the pass after the failed one

			stock, err := valkey.NewClient(*opt)
			require.NoError(t, err)
			t.Cleanup(stock.Close)

			client := &fakeClient{inner: stock}

			prov, err := valkeysegment.New(client, &valkeysegment.Options{
				Segments: map[string]valkeysegment.SegmentOptions{snapAlpha: {Key: snapSetKey}},
			})
			require.NoError(t, err)

			holder, err := snapshot.New(snapAlpha, prov, snapshot.Options{})
			require.NoError(t, err)
			require.NoError(t, holder.Refresh(context.Background()))

			tt.arm(srv, client)

			var logs strings.Builder

			ctx, cancel := context.WithTimeout(
				logctx.With(context.Background(), slog.New(slog.NewTextHandler(&logs, nil))), shutdownBound)
			defer cancel()

			err = holder.Refresh(ctx)
			for _, want := range tt.wantErr {
				require.ErrorIs(t, err, want)
			}

			assert.Contains(t, logs.String(), panicguard.Message)
			assert.Contains(t, logs.String(), tt.wantWork)

			set, _ := holder.Held()
			require.NotNil(t, set)
			assert.ElementsMatch(t, ids, slices.Collect(set.All()), "the last good set stays")

			client.panics, client.panicD = false, false

			srv.answerOnly("", "")

			next, stop := context.WithTimeout(context.Background(), shutdownBound)
			defer stop()

			require.NoError(t, holder.Refresh(next), "the next pass gets the one connection of the pool")
		})
	}
}
