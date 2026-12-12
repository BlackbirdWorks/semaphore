package ddbglobal

import (
	"maps"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// defaultPageBytes is the data that one page of a query evaluates: 1 MB.
const defaultPageBytes = 1 << 20

// Item is the attributes of one item.
type Item = map[string]types.AttributeValue

// stored is an item with the time of the write that made it: the later write wins on every replica.
type stored struct {
	attrs Item
	at    time.Time
	seq   uint64
}

func (s stored) after(other stored) bool {
	return s.at.After(other.at) || (s.at.Equal(other.at) && s.seq > other.seq)
}

// change is a write on its way to the other replicas. A deleted item has nil attrs.
type change struct {
	due    time.Time
	to     string
	key    itemKey
	stored stored
}

// Table is the global table: the replicas, the replication queue and the clock.
type Table struct {
	itemLag  func(partition, sort string) (time.Duration, bool)
	replicas map[string]map[itemKey]stored
	stats    map[string]*Stats
	skew     map[string]time.Duration
	now      time.Time
	queue    []change
	lag      time.Duration
	seq      uint64
	mu       sync.Mutex
	// PageBytes is the most bytes that one query evaluates for one page (DynamoDB: 1 MB).
	pageBytes int
}

// New makes a global table with a replica in each region, at the instant start, with a lag of zero and 1 MB pages.
func New(start time.Time, regions ...string) *Table {
	t := &Table{
		now: start, replicas: map[string]map[itemKey]stored{}, stats: map[string]*Stats{}, pageBytes: defaultPageBytes,
	}

	for _, region := range regions {
		t.replicas[region] = map[itemKey]stored{}
		t.stats[region] = &Stats{}
	}

	return t
}

// SetLag sets the time that a write needs to reach the other replicas.
func (t *Table) SetLag(lag time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.lag = lag
}

// SetItemLag sets the replication time of single items: for an item that lag names (the second result is true) the
// write reaches the other replicas after that time instead of the lag of the table. On AWS the items of a global table
// replicate on their own, with no order across items: a test uses it to deliver one item before another.
func (t *Table) SetItemLag(lag func(partition, sort string) (time.Duration, bool)) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.itemLag = lag
}

// SetPageBytes sets the size that one page of a query evaluates.
func (t *Table) SetPageBytes(size int) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.pageBytes = size
}

// SetSkew sets how far the clock of a region is ahead of the clock of the table (negative: behind). Every write that
// the region takes carries its own time, and the replicas keep the item with the later time: with skew the later write
// can lose.
func (t *Table) SetSkew(region string, skew time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.skew == nil {
		t.skew = map[string]time.Duration{}
	}

	t.skew[region] = skew
}

// Delete removes an item in a region, as a write that replicates: the other replicas drop the item when the delete
// reaches them, unless they hold a later write of it (a TTL delete or a cleanup job). It is true when the item existed.
func (t *Table) Delete(region, partition, sort string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	key := itemKey{pk: partition, sk: sort}
	existed := t.replicas[region][key].attrs != nil

	t.write(region, key, nil)

	return existed
}

// Now is the clock of the table.
func (t *Table) Now() time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()

	return t.now
}

// Advance moves the clock forward and applies the replication that has come due, in the order of the writes.
func (t *Table) Advance(d time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.now = t.now.Add(d)
	t.deliver(false)
}

// Settle applies all the replication that is waiting, as if the lag had passed.
func (t *Table) Settle() {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.deliver(true)
}

// Pending is the number of writes that have not reached every replica.
func (t *Table) Pending() int {
	t.mu.Lock()
	defer t.mu.Unlock()

	return len(t.queue)
}

// Items is the items of a replica: the sort and partition key and the attributes, for a test that looks at the table.
func (t *Table) Items(region string) []Item {
	t.mu.Lock()
	defer t.mu.Unlock()

	out := make([]Item, 0, len(t.replicas[region]))
	for _, held := range t.replicas[region] {
		if held.attrs != nil {
			out = append(out, maps.Clone(held.attrs))
		}
	}

	return out
}

// Region is a client of one replica: the exporter and the reader of that region use it.
func (t *Table) Region(name string) *Client {
	return &Client{table: t, route: func() string { return name }}
}

// Routed is a client that sends each call to the replica that route names at that moment: one routing name in front
// of the replicas.
func (t *Table) Routed(route func() string) *Client { return &Client{table: t, route: route} }

func (t *Table) deliver(all bool) {
	var left []change

	for _, pending := range t.queue {
		if !all && pending.due.After(t.now) {
			left = append(left, pending)

			continue
		}

		held, ok := t.replicas[pending.to][pending.key]
		if !ok || pending.stored.after(held) {
			t.replicas[pending.to][pending.key] = pending.stored
		}
	}

	t.queue = left
}

// write puts the item in a replica and queues it for the others. Called with the lock held.
func (t *Table) write(region string, key itemKey, attrs Item) {
	t.seq++
	made := stored{attrs: attrs, at: t.now.Add(t.skew[region]), seq: t.seq}
	t.replicas[region][key] = made

	lag := t.lag
	if t.itemLag != nil {
		if own, ok := t.itemLag(key.pk, key.sk); ok {
			lag = own
		}
	}

	for other := range t.replicas {
		if other == region {
			continue
		}

		t.queue = append(t.queue, change{
			due:    t.now.Add(lag),
			to:     other,
			key:    key,
			stored: stored{attrs: maps.Clone(attrs), at: made.at, seq: made.seq},
		})
	}
}
