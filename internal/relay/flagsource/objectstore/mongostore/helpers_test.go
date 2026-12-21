package mongostore_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers"
	"github.com/blackbirdworks/semaphore/testhelpers/mongofake"
)

// The database and the key of the tests.
const (
	database   = "flags"
	collection = "flags"
	keyFlags   = "flags.json"
	limit      = 1 << 20

	// The fields of the documents of the tests, and the flag set that a collection of one empty flag a gives.
	fieldID         = "_id"
	fieldFlag       = "flag"
	fieldVariations = "variations"
	fieldVariation  = "variation"
	wantOneFlag     = `{"a":{}}`
	rolesField      = "roles"
	fieldRole       = "role"
	fieldName       = "name"
	fieldOff        = "off"
	fieldDefault    = "defaultRule"
	fieldPercentage = "percentage"
	opSet           = "$set"
)

// lockedBuffer is a log destination that two goroutines can write.
type lockedBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

// read is one Get at the size limit of the tests.
func read(ctx context.Context, store *mongostore.Store, key, etag string) (objectstore.Object, error) {
	got, err := store.Get(ctx, objectstore.GetRequest{Key: key, ETag: etag, Limit: limit})
	if err != nil {
		return got, fmt.Errorf("get: %w", err)
	}

	return got, nil
}

// storeOn builds a store of the database of the tests on the URI; mod adjusts the setting.
func storeOn(t *testing.T, uri string, mod func(*mongostore.Config)) *mongostore.Store {
	t.Helper()

	cfg := &mongostore.Config{URI: storekit.NewSecret(uri), Database: database, Tracing: tracing.Providers{
		TracerProvider: nil,
		MeterProvider:  nil,
		Propagator:     nil,
	}, Wait: nil, Logger: nil, Jitter: nil, DialContext: nil, Client: nil, CABundlePEM: nil, Timing: deltaset.Config{
		Elapsed:        nil,
		Mode:           0,
		Overlap:        0,
		BackstopEvery:  0,
		ReconcileEvery: 0,
		StaleGrace:     0,
	}, RequestTimeout: 0, MinTLSVersion: 0, RequireAcknowledged: false, InsecureSkipVerify: false}
	if mod != nil {
		mod(cfg)
	}

	store, err := mongostore.New(cfg)
	require.NoError(t, err)

	t.Cleanup(func() { testhelpers.LogError(t, store.Close(context.Background())) })

	return store
}

// fakeStore starts a fake server and a store on it.
func fakeStore(t *testing.T, mod func(*mongostore.Config)) (*mongofake.Server, *mongostore.Store) {
	t.Helper()

	srv := mongofake.New(t)

	return srv, storeOn(t, srv.URI(), mod)
}

// flagDoc is a document of a collection of flags, as GO Feature Flag stores it.
func flagDoc(id any, name string, rest ...bson.E) bson.D {
	return append(bson.D{{Key: fieldID, Value: id}, {Key: fieldFlag, Value: name}}, rest...)
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	got, err := l.buf.Write(p)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return l.buf.String()
}

// capturedLogger is a logger of every level and what it wrote.
func capturedLogger() (*slog.Logger, *lockedBuffer) {
	out := &lockedBuffer{}

	return slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: slog.LevelDebug})), out
}

// urlUser is the user info of a connection string: both parts are escaped.
func urlUser(user, password string) string { return url.UserPassword(user, password).String() }

func fmtSprintf(verb string, value any) string { return fmt.Sprintf(verb, value) }

// lastLine is the last line of a log text.
func lastLine(text string) string {
	lines := strings.Split(strings.TrimRight(text, "\n"), "\n")

	return lines[len(lines)-1]
}
