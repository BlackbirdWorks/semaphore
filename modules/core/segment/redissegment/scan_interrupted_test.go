package redissegment_test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"iter"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redissegment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/snapshot"
)

const (
	movedPage    = 2 // the members of a page of the scan server
	replyUnknown = "-ERR unknown command\r\n"
)

// replacedMidScan runs move once, after the first page of the first scan.
type replacedMidScan struct {
	*redissegment.Provider

	move func()
}

// soleFinder is a cluster of one primary.
type soleFinder struct{ node *redis.Client }

// scanServer answers SSCAN with its members, movedPage at a time: the cursor is the offset in the order it holds.
type scanServer struct {
	ln       net.Listener
	conns    map[net.Conn]struct{}
	redirect string
	order    []string
	wg       sync.WaitGroup
	scans    int
	mu       sync.Mutex
}

func newScanServer(t *testing.T, ids []string) *scanServer {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	srv := &scanServer{ln: listener, conns: map[net.Conn]struct{}{}, order: ids}

	srv.wg.Go(func() {
		for {
			conn, acceptErr := listener.Accept()
			if acceptErr != nil {
				return
			}

			srv.mu.Lock()
			srv.conns[conn] = struct{}{}
			srv.mu.Unlock()
			srv.wg.Go(func() { srv.serve(conn) })
		}
	})
	t.Cleanup(func() {
		_ = listener.Close() //nolint:errcheck // best-effort cleanup in test teardown

		srv.replace(nil)
		srv.wg.Wait()
	})

	return srv
}

// replace ends every connection and gives the set the order of another server.
func (s *scanServer) replace(order []string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.order = order

	for conn := range s.conns {
		_ = conn.Close() //nolint:errcheck // best-effort cleanup in test teardown
		delete(s.conns, conn)
	}
}

func (s *scanServer) serve(conn net.Conn) {
	defer func() { _ = conn.Close() }() //nolint:errcheck // best-effort cleanup in test teardown

	reader := bufio.NewReader(conn)

	for {
		args, err := readArgs(reader)
		if err != nil {
			return
		}

		reply := replyUnknown // the handshake: the client goes on with RESP2

		if strings.EqualFold(args[0], "SSCAN") {
			reply = s.page(args[2])
		}

		_, err = io.WriteString(conn, reply)
		if err != nil {
			return
		}
	}
}

func (s *scanServer) page(cursor string) string {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.scans++

	if s.redirect != "" {
		return s.redirect
	}

	start, err := strconv.Atoi(cursor)
	if err != nil {
		return "-ERR invalid cursor\r\n"
	}

	end, next := min(start+movedPage, len(s.order)), "0"
	if end < len(s.order) {
		next = strconv.Itoa(end)
	}

	bulk := func(text string) string { return "$" + strconv.Itoa(len(text)) + "\r\n" + text + "\r\n" }

	var reply strings.Builder

	_, _ = reply.WriteString("*2\r\n" + bulk(next) + "*" + strconv.Itoa(end-start) + "\r\n")

	for _, member := range s.order[start:end] {
		_, _ = reply.WriteString(bulk(member))
	}

	return reply.String()
}

// readArgs reads one command, an array of bulk strings.
func readArgs(reader *bufio.Reader) ([]string, error) {
	length := func() (int, error) {
		line, err := reader.ReadString('\n')
		if err != nil {
			return 0, fmt.Errorf("read a length: %w", err)
		}

		return strconv.Atoi(strings.TrimSpace(line[1:]))
	}

	count, err := length()
	if err != nil {
		return nil, err
	}

	args := make([]string, count)

	for i := range args {
		size, sizeErr := length()
		if sizeErr != nil {
			return nil, sizeErr
		}

		buf := make([]byte, size+len("\r\n"))

		_, sizeErr = io.ReadFull(reader, buf)
		if sizeErr != nil {
			return nil, fmt.Errorf("read an argument: %w", sizeErr)
		}

		args[i] = string(buf[:size])
	}

	return args, nil
}

func (m *replacedMidScan) Members(ctx context.Context, name string) iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		read := 0

		for id, err := range m.Provider.Members(ctx, name) {
			if !yield(id, err) {
				return
			}

			read++
			if read == movedPage && m.move != nil {
				move := m.move
				m.move = nil

				move()
			}
		}
	}
}

func (f soleFinder) MasterForKey(context.Context, string) (*redis.Client, error) { return f.node, nil }

// TestHolder_Refresh_ScanConnectionReplaced pins that a snapshot holds every member of the set when the connection of
// the scan is replaced between two pages by one to a server that orders the set in another way.
func TestHolder_Refresh_ScanConnectionReplaced(t *testing.T) {
	t.Parallel()

	ids := []string{"a", "b", "c", "d", "e", "f"}

	tests := []struct {
		name        string
		wantMembers []string
		cluster     bool
		noNode      bool // a hand-built client that is passed without the Node option
	}{
		{name: "a node client", wantMembers: ids},
		{name: "a node client without the Node option", noNode: true, wantMembers: ids},
		{name: "the primary of a cluster", cluster: true, wantMembers: ids},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newScanServer(t, ids)
			node := redis.NewClient(&redis.Options{Addr: srv.ln.Addr().String()})

			t.Cleanup(func() { _ = node.Close() }) //nolint:errcheck // best-effort cleanup in test teardown

			opts := &redissegment.Options{
				Segments:   map[string]redissegment.SegmentOptions{snapAlpha: {}},
				Deployment: redissegment.DeploymentStandalone,
				Node:       node,
			}
			if tt.noNode {
				opts.Node = nil
			}

			if tt.cluster {
				opts.Deployment, opts.Node, opts.Primaries = redissegment.DeploymentCluster, nil, soleFinder{node}
			}

			prov, err := redissegment.New(node, opts)
			require.NoError(t, err)

			backwards := slices.Clone(ids)
			slices.Reverse(backwards)

			holder, err := snapshot.New(snapAlpha, &replacedMidScan{
				Provider: prov, move: func() { srv.replace(backwards) },
			}, snapshot.Options{})
			require.NoError(t, err)
			require.NoError(t, holder.Refresh(context.Background()))

			set, _ := holder.Held()
			require.NotNil(t, set)
			assert.ElementsMatch(t, tt.wantMembers, slices.Collect(set.All()))
		})
	}
}

// answerScans makes the server answer every SSCAN with reply, or with its members again when reply is empty, and
// returns how many SSCAN it has had.
func (s *scanServer) answerScans(reply string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.redirect = reply

	return s.scans
}

// setOrder changes the members of the set.
func (s *scanServer) setOrder(order []string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.order = order
}

// TestHolder_Refresh_ScanRedirected pins that a redirected scan is read again a bounded number of times, that the last
// good set stays and that a later pass reads it.
func TestHolder_Refresh_ScanRedirected(t *testing.T) {
	t.Parallel()

	ids := []string{"a", "b", "c", "d"}
	after := []string{"c", "d", "e", "f", "g"}

	tests := []struct {
		name  string
		reply string
		// wantMembers is what the server has when it stops redirecting, and what the next pass must hold.
		wantMembers []string
		cluster     bool
	}{
		{
			name: "MOVED to a node client", reply: "-MOVED 0 127.0.0.1:1\r\n",
			wantMembers: after,
		},
		{
			name: "MOVED to the primary of a cluster", reply: "-MOVED 0 127.0.0.1:1\r\n",
			cluster: true, wantMembers: after,
		},
		{
			name: "ASK to the primary of a cluster", reply: "-ASK 0 127.0.0.1:1\r\n",
			cluster: true, wantMembers: after,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := newScanServer(t, ids)
			node := redis.NewClient(&redis.Options{Addr: srv.ln.Addr().String()})

			t.Cleanup(func() { _ = node.Close() }) //nolint:errcheck // best-effort cleanup in test teardown

			opts := &redissegment.Options{
				Segments:   map[string]redissegment.SegmentOptions{snapAlpha: {}},
				Deployment: redissegment.DeploymentStandalone,
				Node:       node,
			}
			if tt.cluster {
				opts.Deployment, opts.Node, opts.Primaries = redissegment.DeploymentCluster, nil, soleFinder{node}
			}

			prov, err := redissegment.New(node, opts)
			require.NoError(t, err)

			holder, err := snapshot.New(snapAlpha, prov, snapshot.Options{})
			require.NoError(t, err)
			require.NoError(t, holder.Refresh(context.Background()))

			before := srv.answerScans(tt.reply)

			require.ErrorIs(t, holder.Refresh(context.Background()), segment.ErrScanInterrupted)
			assert.Equal(t, 1+segment.MaxScanRestarts, srv.answerScans("")-before)

			set, _ := holder.Held()
			require.NotNil(t, set)
			assert.ElementsMatch(t, ids, slices.Collect(set.All()), "the last good set stays")

			srv.setOrder(after)
			require.NoError(t, holder.Refresh(context.Background()))

			set, _ = holder.Held()
			require.NotNil(t, set)
			assert.ElementsMatch(t, tt.wantMembers, slices.Collect(set.All()))
		})
	}
}
