package admintest

import (
	"net"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const (
	clusterSlots = 16384
	argsOfSlots  = 2 // CLUSTER SLOTS
)

// StartStubCluster starts n stubs that answer as the masters of one cluster do (CLUSTER SLOTS shares the slots in
// equal ranges, ROLE says master). Each keeps its own keys: a test seeds every node with what it holds. Closed when
// the test ends.
func StartStubCluster(t *testing.T, n int) []*Stub {
	t.Helper()

	nodes := make([]*Stub, n)
	for i := range nodes {
		nodes[i] = StartStub(t, false)
	}

	for _, node := range nodes {
		node.peers = nodes
	}

	return nodes
}

// FailScan makes the server answer every SCAN with an error of its own.
func (s *Stub) FailScan() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.scanFails = true
}

// HandOverScans makes the next times pages of SSCAN that carry a cursor of an earlier page end the connection instead
// of being answered, as when a set is handed over to another server between two pages: that server keeps the members
// in another order, so the cursor means nothing to it.
func (s *Stub) HandOverScans(times int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.handOvers, s.pagedScan = times, true
}

// scanPageOf is the page of keys that SCAN with cursor answers, and the next cursor. The caller holds the lock.
func (s *Stub) scanPageOf(keys []string, cursor string) ([]string, string) {
	if !s.pagedScan {
		return keys, "0"
	}

	if s.reversed {
		slices.Reverse(keys)
	}

	//nolint:errcheck // test stub parses/writes controlled protocol fixture
	from, _ := strconv.Atoi(cursor)
	from = min(from, len(keys))
	end := min(from+stubPage, len(keys))

	if end == len(keys) {
		return keys[from:end], "0"
	}

	return keys[from:end], strconv.Itoa(end)
}

// handOverAt is the hand-over of HandOverScans, at a page of SSCAN with cursor. The caller holds the lock.
func (s *Stub) handOverAt(cursor string) {
	if cursor == "0" || s.handOvers == 0 {
		return
	}

	s.handOvers--
	s.reversed = !s.reversed
	s.dropped = true
}

// EmptyRole makes the server answer every ROLE with an empty array, which a real server never does.
func (s *Stub) EmptyRole() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.emptyRole = true
}

// WrongRole makes the server answer every ROLE with an array whose first element is a number, which a real server
// never does.
func (s *Stub) WrongRole() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.wrongRole = true
}

// HoldScan makes the server hold every SCAN until the test ends: the command waits, and its client may give up.
func (s *Stub) HoldScan(t *testing.T) {
	t.Helper()

	gate := make(chan struct{})

	s.mu.Lock()
	s.gate = gate
	s.mu.Unlock()

	t.Cleanup(func() { close(gate) })
}

// waitAtGate waits at the gate of HoldScan, when there is one, before a SCAN runs.
func (s *Stub) waitAtGate(name string) {
	if name != opSCAN {
		return
	}

	s.mu.Lock()
	gate := s.gate
	s.mu.Unlock()

	if gate != nil {
		<-gate
	}
}

// cluster answers CLUSTER SLOTS of a stub that belongs to a cluster; the other forms are not supported.
func (s *Stub) cluster(args []string) string {
	if len(s.peers) == 0 || len(args) != argsOfSlots || !strings.EqualFold(args[1], "SLOTS") {
		return "-ERR This instance has cluster support disabled\r\n"
	}

	var out strings.Builder

	_, _ = out.WriteString("*" + strconv.Itoa(len(s.peers)) + "\r\n")

	for i, node := range s.peers {
		//nolint:errcheck // test stub parses/writes controlled protocol fixture
		host, port, _ := net.SplitHostPort(node.Addr())
		start, end := firstSlot(i, len(s.peers)), firstSlot(i+1, len(s.peers))-1

		_, _ = out.WriteString("*3\r\n:" + strconv.Itoa(start) + "\r\n:" + strconv.Itoa(end) + "\r\n")
		_, _ = out.WriteString("*3\r\n" + bulk(host) + ":" + port + "\r\n" + bulk("node"+strconv.Itoa(i)))
	}

	return out.String()
}

func firstSlot(i, n int) int { return (i*clusterSlots + n - 1) / n }
