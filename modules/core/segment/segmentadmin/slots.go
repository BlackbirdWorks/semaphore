package segmentadmin

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// A SCAN of the keys of a node gets no redirect: a slot that moves to another node while the nodes are scanned takes
// its keys past the scan. So a scan of a cluster is whole only when every slot had one owner, the same before and
// after it, and none was migrating.

const (
	clusterSlots = 16384
	// slotFields is the index of the first slot field of a line of CLUSTER NODES.
	slotFields = 8
	flagsField = 2
	// epochField is the config epoch of the node, which grows when it takes a slot over.
	epochField = 6
)

// ErrSlotsUnknown is the error of a cluster whose CLUSTER NODES does not tell which slots the asked server serves,
// as a proxy or a serverless service that presents a cluster may answer: no scan of its keys can be proven whole.
var ErrSlotsUnknown = fmt.Errorf(
	"%w: CLUSTER NODES does not say which slots the server serves, so a read of the member keys cannot be checked: "+
		"use the set layout, or connect to the cluster itself instead of a proxy",
	ErrStore)

// SlotMap collects what each master of a cluster says in CLUSTER NODES about the slots that it serves itself.
type SlotMap struct {
	nodes   []string
	ranges  [][2]int
	needed  []int
	covered int
	moving  bool
}

// Need narrows what the view has to cover to these slots, for a scan of keys that all live in them. With none, every
// slot has to be covered.
func (m *SlotMap) Need(slots ...int) { m.needed = slots }

// Covers tells whether one of the masters that were added serves the slot.
func (m *SlotMap) Covers(slot int) bool {
	return slices.ContainsFunc(m.ranges, func(r [2]int) bool { return slot >= r[0] && slot <= r[1] })
}

// Add reads the reply of CLUSTER NODES of the node with this name: its own line only, which alone tells the slots that
// migrate from or to it.
func (m *SlotMap) Add(node, reply string) {
	for line := range strings.Lines(reply) {
		fields := strings.Fields(line)
		if len(fields) < slotFields || !slices.Contains(strings.Split(fields[flagsField], ","), "myself") {
			continue
		}

		for _, slots := range fields[slotFields:] {
			if strings.HasPrefix(slots, "[") {
				m.moving = true

				continue
			}

			from, until, ranged := strings.Cut(slots, "-")
			if !ranged {
				until = from
			}

			first, errFirst := strconv.Atoi(from)
			last, errLast := strconv.Atoi(until)

			if errFirst == nil && errLast == nil {
				m.covered += last - first + 1
				m.ranges = append(m.ranges, [2]int{first, last})
			}
		}

		// the epoch tells a slot that moved away and back between two views, which leaves the shares as they were
		m.nodes = append(m.nodes, node+" "+fields[epochField]+" "+strings.Join(fields[slotFields:], " "))
	}
}

// View is the owners of the slots, equal for two reads that found the same. It fails with
// [segment.ErrScanInterrupted] while a slot migrates, or when the masters that were asked do not serve every slot
// between them: the client has not learnt the cluster as it is now, or a failover is under way.
func (m *SlotMap) View() (string, error) {
	switch {
	case len(m.nodes) == 0:
		return "", ErrSlotsUnknown
	case m.moving:
		return "", fmt.Errorf("%w: a slot of the cluster is migrating", segment.ErrScanInterrupted)
	case !m.Whole():
		return "", fmt.Errorf("%w: the masters that were scanned serve %d of %d slots",
			segment.ErrScanInterrupted, m.covered, clusterSlots)
	}

	slices.Sort(m.nodes)

	return strings.Join(m.nodes, "\n"), nil
}

// Whole tells whether the masters that were added serve every slot that the view has to cover (see [SlotMap.Need]).
func (m *SlotMap) Whole() bool {
	if len(m.needed) == 0 {
		return m.covered == clusterSlots
	}

	return !slices.ContainsFunc(m.needed, func(slot int) bool { return !m.Covers(slot) })
}

// ScanSlots runs scan over the masters of a cluster and fails with [segment.ErrScanInterrupted] when view (see
// [SlotMap]) is not the same before and after it.
func ScanSlots(ctx context.Context, view func(context.Context) (string, error), scan func() error) error {
	before, err := view(ctx)
	if err != nil {
		return err
	}

	err = scan()
	if err != nil {
		return err
	}

	after, err := view(ctx)
	if err != nil {
		return err
	}

	if before != after {
		return fmt.Errorf("%w: the owners of the slots changed during the scan", segment.ErrScanInterrupted)
	}

	return nil
}
