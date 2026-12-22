package dialtest

import (
	"net"
	"strconv"
	"strings"
	"testing"
)

// The hash slots of a cluster, and the arguments the stub reads by position.
const (
	clusterSlots = 16384
	crcPoly      = 0x1021
	crcTop       = 0x8000
	crcMask      = 0xffff
	byteBits     = 8
	argsOfMoved  = 2 // CLUSTER SLOTS
)

// topology is a cluster of stubs: the slots are shared out in equal ranges, a key lives on the stub of its slot, and a
// GET of a key on another stub is answered with MOVED.
type topology struct{ nodes []*Stub }

// Cluster is stubs that answer as the nodes of a Redis cluster do (CLUSTER SLOTS, MOVED).
type Cluster struct{ topo *topology }

// StartCluster starts a cluster of n stubs.
func StartCluster(t *testing.T, n int) *Cluster {
	t.Helper()

	topo := &topology{}

	for range n {
		node := StartStub(t, nil, nil)
		node.extra.topology = topo
		topo.nodes = append(topo.nodes, node)
	}

	return &Cluster{topo: topo}
}

// Addresses are the host:port of the nodes.
func (c *Cluster) Addresses() []string {
	out := make([]string, 0, len(c.topo.nodes))

	for _, node := range c.topo.nodes {
		out = append(out, node.Address())
	}

	return out
}

// Nodes are the stubs of the cluster, in slot order.
func (c *Cluster) Nodes() []*Stub { return c.topo.nodes }

// Put sets a key on the node that owns its slot (any node routes it).
func (c *Cluster) Put(key, value string) { c.topo.nodes[0].Put(key, value) }

// Delete removes a key from the node that owns its slot.
func (c *Cluster) Delete(key string) { c.topo.owner(key).Delete(key) }

func (t *topology) index(key string) int {
	return int(slotOf(key)) * len(t.nodes) / clusterSlots
}

// firstSlot is the first slot of node i: the lowest slot that index maps to i (a ceiling division), so the ranges that
// CLUSTER SLOTS advertises are the ones that index answers by.
func (t *topology) firstSlot(i int) int {
	return (i*clusterSlots + len(t.nodes) - 1) / len(t.nodes)
}

func (t *topology) owner(key string) *Stub { return t.nodes[t.index(key)] }

// route answers CLUSTER SLOTS and the MOVED of a GET on the wrong node; handled is false for every other command.
func (t *topology) route(self *Stub, name string, args []string) (string, bool) {
	switch {
	case name == "CLUSTER" && len(args) == argsOfMoved && strings.EqualFold(args[1], "SLOTS"):
		var out strings.Builder

		_, _ = out.WriteString("*" + strconv.Itoa(len(t.nodes)) + "\r\n")

		for i, node := range t.nodes {
			//nolint:errcheck // best-effort stub teardown or simulated partial write
			host, port, _ := net.SplitHostPort(node.Address())
			start, end := t.firstSlot(i), t.firstSlot(i+1)-1

			_, _ = out.WriteString("*3\r\n:" + strconv.Itoa(start) + "\r\n:" + strconv.Itoa(end) + "\r\n")
			_, _ = out.WriteString("*3\r\n" + bulk(host) + ":" + port + "\r\n" + bulk("node"+strconv.Itoa(i)))
		}

		return out.String(), true
	case keyed(name) && len(args) >= argsOfGet:
		if owner := t.owner(args[1]); owner != self {
			return "-MOVED " + strconv.Itoa(int(slotOf(args[1]))) + " " + owner.Address() + "\r\n", true
		}
	}

	return "", false
}

// slotOf is the hash slot of a key: CRC16 of the key, or of its {hash tag}, modulo 16384.
func slotOf(key string) uint16 {
	if open := strings.IndexByte(key, '{'); open >= 0 {
		if end := strings.IndexByte(key[open+1:], '}'); end > 0 {
			key = key[open+1 : open+1+end]
		}
	}

	var crc uint16

	for i := range len(key) {
		crc ^= uint16(key[i]) << byteBits

		for range byteBits {
			if crc&crcTop != 0 {
				crc = crc<<1 ^ crcPoly
			} else {
				crc <<= 1
			}
		}
	}

	return (crc & crcMask) % clusterSlots
}
