package events

import (
	"cmp"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

var (
	// ErrNoUsageStore is returned when no exporter of the configuration writes usage to a store.
	ErrNoUsageStore = service.ErrNoUsageStore
	// ErrUnknownUsageStore is returned for the name of an entry that does not write usage to a store.
	ErrUnknownUsageStore = service.ErrUnknownUsageStore
)

// UsageSource is what reads back the counters that an exporter writes: the connection, the prefix and the retentions
// of the entry.
type UsageSource struct {
	// Dial makes the client; called at the first read, and again after a failed dial.
	Dial func() (valkey.Client, error)
	// Now is the clock of the reader; nil is the wall clock.
	Now func() time.Time
	// KeyPrefix is the prefix of the keys of the entry.
	KeyPrefix string
	// HourlyRetention and DailyRetention are the retentions of the entry, zero for a kind that is off.
	HourlyRetention, DailyRetention time.Duration
	// LastUsedRetention is how long the last use of a flag is kept; zero keeps it for ever.
	LastUsedRetention time.Duration
}

// lazyReader is the reader of one entry. The client is dialled by the first read, like the exporter does: a store
// that is down when the relay starts does not stop the relay, and the next request dials again.
type lazyReader struct {
	source   *UsageSource
	client   valkey.Client
	reader   *usage.Client
	identity string
	mu       sync.Mutex
}

func (l *lazyReader) get() (*usage.Client, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.reader != nil {
		return l.reader, nil
	}

	client, err := l.source.Dial()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", usage.ErrStore, err)
	}

	opts := []usage.ValkeyOption{
		usage.WithKeyPrefix(l.source.KeyPrefix),
		usage.WithHourlyRetention(l.source.HourlyRetention),
		usage.WithDailyRetention(l.source.DailyRetention),
		usage.WithLastUsedRetention(l.source.LastUsedRetention),
	}
	if l.source.Now != nil {
		opts = append(opts, usage.WithClock(l.source.Now))
	}

	reader := usage.NewValkey(client, opts...)

	l.client, l.reader = client, reader

	return reader, nil
}

func (l *lazyReader) close() {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.client != nil {
		l.client.Close()
	}

	l.client, l.reader = nil, nil
}

// usageReaders are the readers of the exporters of one generation, in the order of their names.
type usageReaders struct {
	byName map[string]*lazyReader
	names  []string
}

// syncReaders makes the readers of the exporters that write to a store and publishes them. A reader of an entry that
// did not change is kept. It returns the readers that went: the caller closes them after it released the lock, so that
// the readers are published in the step that publishes the exporters, and two reloads can never publish them in the
// other order. The reload lock is held.
func (r *Runtime) syncReaders(defs []ExporterDef) []*lazyReader {
	old := r.readers.Load()
	next := &usageReaders{byName: map[string]*lazyReader{}}

	for i := range defs {
		def := &defs[i]
		if def.Usage == nil {
			continue
		}

		if prev, ok := old.find(def.Name); ok && prev.identity == def.Identity {
			next.byName[def.Name] = prev
		} else {
			next.byName[def.Name] = &lazyReader{source: def.Usage, identity: def.Identity}
		}

		next.names = append(next.names, def.Name)
	}

	slices.Sort(next.names)
	r.readers.Store(next)

	if old == nil {
		return nil
	}

	var leaving []*lazyReader

	for name, prev := range old.byName {
		if kept, ok := next.byName[name]; !ok || kept != prev {
			leaving = append(leaving, prev)
		}
	}

	return leaving
}

func (u *usageReaders) find(name string) (*lazyReader, bool) {
	if u == nil {
		return nil, false
	}

	found, ok := u.byName[name]

	return found, ok
}

// UsageReader returns the reader of the usage store of an exporter, with the name of the entry. The empty name is the
// first entry by name. [ErrNoUsageStore] says that there is none; [ErrUnknownUsageStore] that the name is not one.
func (r *Runtime) UsageReader(name string) (*usage.Client, string, error) {
	current := r.readers.Load()
	if current == nil || len(current.names) == 0 {
		return nil, "", ErrNoUsageStore
	}

	name = cmp.Or(name, current.names[0])

	found, ok := current.find(name)
	if !ok {
		return nil, "", ErrUnknownUsageStore
	}

	reader, err := found.get()

	return reader, name, err
}

// UsageStoreNames are the names of the entries that write usage to a store, sorted.
func (r *Runtime) UsageStoreNames() []string {
	current := r.readers.Load()
	if current == nil {
		return nil
	}

	return slices.Clone(current.names)
}

func (r *Runtime) closeReaders() {
	current := r.readers.Swap(nil)
	if current == nil {
		return
	}

	for _, found := range current.byName {
		found.close()
	}
}
