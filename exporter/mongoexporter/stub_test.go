package mongoexporter_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/mongoexporter"
)

// The kinds of a [call].
const (
	kindBulk   = "bulk"
	kindIndex  = "index"
	kindClose  = "close"
	collBucket = "p_buckets"
	collLast   = "p_last"
)

// testClock is a clock that a test moves by hand, safe for concurrent use.
type testClock struct{ ns atomic.Int64 }

// call is one thing the stub saw: a bulk write or an index creation on a collection, or the close.
type call struct {
	collection string
	kind       string
	writes     []mongo.WriteModel
	indexes    []mongo.IndexModel
	bounded    bool
}

// stub is a [mongoexporter.Database] that records what it is asked and answers from a script.
type stub struct {
	// bulkErrs are the answers of the bulk writes, in the order they come (a missing one is success); indexErr fails
	// every creation of indexes.
	indexErr error
	// indexErrs are the answers of the index commands, in the order they come; a missing one is indexErr.
	indexErrs []error
	bulkErrs  []error
	calls     []call
	mu        sync.Mutex
}

// now is the one instant of the tests.
func now() time.Time { return time.Date(2099, 6, 15, 12, 0, 0, 0, time.UTC) }

func newClock(at time.Time) *testClock {
	c := &testClock{}
	c.ns.Store(at.UnixNano())

	return c
}

func (c *testClock) Now() time.Time { return time.Unix(0, c.ns.Load()).UTC() }

func (c *testClock) Advance(d time.Duration) { c.ns.Add(int64(d)) }

func usageEvent(set, flag string, count int64, lastUsed time.Time) *exporter.UsageEvent {
	return exporter.NewUsageEvent(&exporter.UsageEventParams{
		FlagSet:     set,
		Key:         flag,
		Count:       count,
		LastUsed:    lastUsed,
		WindowStart: lastUsed.Add(-time.Minute),
		WindowEnd:   lastUsed,
	})
}

func (s *stub) BulkWrite(ctx context.Context, collection string, models []mongo.WriteModel) error {
	_, bounded := ctx.Deadline()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.calls = append(s.calls, call{kind: kindBulk, collection: collection, writes: models, bounded: bounded})

	var err error
	if len(s.bulkErrs) > 0 {
		err = s.bulkErrs[0]
		s.bulkErrs = s.bulkErrs[1:]
	}

	return err
}

func (s *stub) CreateIndexes(ctx context.Context, collection string, models []mongo.IndexModel) error {
	_, bounded := ctx.Deadline()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.calls = append(s.calls, call{kind: kindIndex, collection: collection, indexes: models, bounded: bounded})

	if len(s.indexErrs) > 0 {
		err := s.indexErrs[0]
		s.indexErrs = s.indexErrs[1:]

		return err
	}

	return s.indexErr
}

func (s *stub) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.calls = append(s.calls, call{kind: kindClose})
}

// seen are the calls of a kind so far.
func (s *stub) seen(kind string) []call {
	s.mu.Lock()
	defer s.mu.Unlock()

	var out []call

	for _, c := range s.calls {
		if c.kind == kind {
			out = append(out, c)
		}
	}

	return out
}

// render writes the bulk writes as text, one operation to a line, in extended JSON.
func render(calls []call) string {
	var out strings.Builder

	for _, c := range calls {
		fmt.Fprintf(&out, "%s\n", c.collection)

		for _, model := range c.writes {
			//nolint:errcheck // optional type assertion in test fake or helper
			upd, _ := model.(*mongo.UpdateOneModel)
			fmt.Fprintf(&out, "  filter %s\n  update %s\n  upsert %v\n", ext(upd.Filter), ext(upd.Update), *upd.Upsert)
		}
	}

	return out.String()
}

func ext(v any) string {
	raw, err := bson.MarshalExtJSON(v, false, false)
	if err != nil {
		return "ERROR " + err.Error()
	}

	return string(raw)
}

// dialTo is a Dial that hands out the stub and counts the dials.
func dialTo(s *stub, dials *atomic.Int32) func() (mongoexporter.Database, error) {
	return func() (mongoexporter.Database, error) {
		dials.Add(1)

		return s, nil
	}
}
