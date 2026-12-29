package admintest

import (
	"cmp"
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

// RedirectPages makes the server answer every page of SSCAN that carries a cursor of an earlier page with this error
// ("MOVED <slot> <addr>" or "ASK <slot> <addr>"), as a server does once the slot of the set left it.
func (s *Stub) RedirectPages(reply string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.redirect = reply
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
	if len(s.peers) > 0 && len(args) == argsOfSlots && strings.EqualFold(args[1], "NODES") {
		return s.clusterNodesReply()
	}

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

// SlotViews scripts what the next CLUSTER NODES of the stub say it serves (the slot fields of its own line, with any
// migration marker), one for each call; "" is the share it serves and the last one stays.
func (s *Stub) SlotViews(views ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.slotViews = views
}

// DenyClusterNodes makes the server answer CLUSTER NODES as to a user whose ACL lacks it, until called with false.
func (s *Stub) DenyClusterNodes(deny bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.noNodes = deny
}

// VirtualSlots makes CLUSTER NODES of the server mark no line as its own, as a proxy that presents a cluster may.
func (s *Stub) VirtualSlots() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.virtualNodes = true
}

// Epochs scripts the config epoch of its own line in the next CLUSTER NODES of the stub, one for each call; the last
// one stays.
func (s *Stub) Epochs(epochs ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.epochs = epochs
}

// clusterNodesReply is CLUSTER NODES of a stub of a cluster: one line for each master. The caller holds the lock.
func (s *Stub) clusterNodesReply() string {
	if s.noNodes {
		return "-NOPERM this user has no permissions to run the 'cluster|nodes' command\r\n"
	}

	var out strings.Builder

	for i, node := range s.peers {
		epoch := "1"
		slots := strconv.Itoa(firstSlot(i, len(s.peers))) + "-" + strconv.Itoa(firstSlot(i+1, len(s.peers))-1)
		flags := "master"

		if node == s && !s.virtualNodes {
			flags = "myself,master"

			if len(s.epochs) > 0 {
				epoch = s.epochs[0]
			}

			if len(s.epochs) > 1 {
				s.epochs = s.epochs[1:]
			}

			if len(s.slotViews) > 0 {
				slots = cmp.Or(s.slotViews[0], slots)
			}

			if len(s.slotViews) > 1 {
				s.slotViews = s.slotViews[1:]
			}
		}

		_, _ = out.WriteString("node" + strconv.Itoa(i) + " " + node.Addr() + "@0 " + flags +
			" - 0 0 " + epoch + " connected " + slots + "\n")
	}

	return bulk(out.String())
}

func firstSlot(i, n int) int { return (i*clusterSlots + n - 1) / n }
