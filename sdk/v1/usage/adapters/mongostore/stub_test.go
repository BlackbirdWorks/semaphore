package mongostore_test

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/mongostore"
)

//go:embed testdata/fixtures
var fixturesFS embed.FS

var errRefused = errors.New("dial tcp secret-host:27017: refused")

const (
	fieldID     = "_id"
	flagSetName = "default"
	flagA       = "a"
	flagB       = "b"
)

// call is one find the stub received.
type call struct {
	opts       *options.FindOptionsBuilder
	collection string
	filter     bson.D
}

// reply is what the stub answers to one find: the documents (each a bson.D), an error before the cursor, or an error
// that the cursor reports after its documents.
type reply struct {
	err       error
	streamErr error
	docs      []any
}

// stub is a hand-written find function: it records the finds and answers them in order from the replies (an empty
// answer after the last).
type stub struct {
	Find    mongostore.FindFunc
	replies []reply
	calls   []call
	mu      sync.Mutex
}

func newStub(replies ...reply) *stub {
	fake := &stub{replies: replies}

	fake.Find = func(
		_ context.Context, collection string, filter bson.D, opts *options.FindOptionsBuilder,
	) (*mongo.Cursor, error) {
		fake.mu.Lock()
		defer fake.mu.Unlock()

		fake.calls = append(fake.calls, call{collection: collection, filter: filter, opts: opts})

		var answer reply
		if len(fake.replies) >= len(fake.calls) {
			answer = fake.replies[len(fake.calls)-1]
		}

		if answer.err != nil {
			return nil, answer.err
		}

		return mongo.NewCursorFromDocuments(answer.docs, answer.streamErr, nil)
	}

	return fake
}

// bucket is a document of the buckets collection, as the exporter writes it.
func bucket(res string, start int64, flag string, n any) bson.D {
	return bson.D{
		{Key: fieldID, Value: bson.D{
			{Key: "s", Value: flagSetName}, {Key: "r", Value: res}, {Key: "b", Value: start}, {Key: "f", Value: flag},
		}},
		{Key: "n", Value: n},
	}
}

// lastDoc is a document of the last use collection.
func lastDoc(flag string, at any) bson.D {
	return bson.D{
		{Key: fieldID, Value: bson.D{{Key: "s", Value: flagSetName}, {Key: "f", Value: flag}}},
		{Key: "at", Value: at},
	}
}

// render writes the finds of the stub as text: the collection kind, the filter, the options. A list of keys is shown by
// its length, so that a thousand keys stay readable.
func render(t *testing.T, calls []call) string {
	t.Helper()

	var out strings.Builder

	for i, one := range calls {
		var opts options.FindOptions

		for _, apply := range one.opts.List() {
			require.NoError(t, apply(&opts))
		}

		name := strings.TrimPrefix(one.collection, "semaphore_usage")
		fmt.Fprintf(&out, "-- find %d on %s\nfilter: %s\n", i+1, name, ext(t, one.filter))

		if opts.Sort != nil {
			fmt.Fprintf(&out, "sort: %s\n", ext(t, opts.Sort))
		}

		if opts.Projection != nil {
			fmt.Fprintf(&out, "projection: %s\n", ext(t, opts.Projection))
		}

		if opts.Collation != nil {
			fmt.Fprintf(&out, "collation: %s\n", opts.Collation.Locale)
		}

		if opts.Limit != nil {
			fmt.Fprintf(&out, "limit: %d\n", *opts.Limit)
		}
	}

	return out.String()
}

func ext(t *testing.T, doc any) string {
	t.Helper()

	raw, err := bson.MarshalExtJSON(doc, false, false)
	require.NoError(t, err)

	return string(raw)
}

// testClock is a clock a test steps.
type testClock struct{ nanos atomic.Int64 }

func newClock(at time.Time) *testClock {
	c := &testClock{}
	c.nanos.Store(at.UnixNano())

	return c
}

func (c *testClock) Now() time.Time { return time.Unix(0, c.nanos.Load()).UTC() }

// at is the clock of the tests at the start.
func at() time.Time { return time.Date(2099, 6, 16, 12, 0, 0, 0, time.UTC) }

func hourStart(h int) time.Time { return time.Date(2099, 6, 15, h, 0, 0, 0, time.UTC) }

func newStore(t *testing.T, fake *stub) *mongostore.Store {
	t.Helper()

	reader, err := mongostore.New(fake.Find, "", mongostore.WithNow(newClock(at()).Now))
	require.NoError(t, err)

	return reader
}

// passed hands the error of a call on, wrapped, so that it keeps its class and a nil stays nil.
func passed(err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("%w", err)
}
