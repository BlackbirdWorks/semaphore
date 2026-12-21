package postgresstore_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/postgresstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
)

// The table and the key of the tests, and the flag set that a table of one empty flag a gives.
const (
	table       = "flags"
	keyFlags    = "flags.json"
	limit       = 1 << 20
	wantOneFlag = `{"a":{}}`
	flagA       = "a"
	reader      = "reader"
	readerPW    = "reader-pw"
	colBody     = "body"
	msgColumn   = "column"
)

const goffWant = `{"alpha":{"count":3,"off":false,"percentage":12.5},` +
	`"zeta":{"targeting":[{"query":"key eq \"x\"","variation":"on"}],"variations":{"on":true}}}`

// limitArg is the bind parameter that carries the limit of the tests.
const limitArg = "1048576"

// lockedBuffer is a log destination that two goroutines can write.
type lockedBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

// read is one Get at the size limit of the tests.
func read(ctx context.Context, store *postgresstore.Store, key, etag string) (objectstore.Object, error) {
	got, err := store.Get(ctx, objectstore.GetRequest{Key: key, ETag: etag, Limit: limit})
	if err != nil {
		return got, fmt.Errorf("get: %w", err)
	}

	return got, nil
}

// storeOn builds a store on the URI; mod adjusts the setting.
func storeOn(t *testing.T, uri string, mod func(*postgresstore.Config)) *postgresstore.Store {
	t.Helper()

	cfg := &postgresstore.Config{URI: storekit.NewSecret(uri), Tracing: tracing.Providers{
		TracerProvider: nil,
		MeterProvider:  nil,
		Propagator:     nil,
	}, Logger: nil, Client: nil, Columns: postgresstore.Columns{
		FlagName: "",
		Flagset:  "",
		Config:   "",
	}, CABundlePEM: nil, Timing: deltaset.Config{
		Elapsed:        nil,
		Mode:           0,
		Overlap:        0,
		BackstopEvery:  0,
		ReconcileEvery: 0,
		StaleGrace:     0,
	}, MinTLSVersion: 0, RequestTimeout: 0}
	if mod != nil {
		mod(cfg)
	}

	store, err := postgresstore.New(t.Context(), cfg)
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	return store
}

// fakeStore starts a fake server and a store on it.
func fakeStore(t *testing.T, mod func(*postgresstore.Config)) (*pgfake.Server, *postgresstore.Store) {
	t.Helper()

	srv := pgfake.New(t)

	return srv, storeOn(t, srv.URI(reader, readerPW), mod)
}

// goffRows are the rows of a table as GO Feature Flag stores it, in no order.
func goffRows() []pgfake.Row {
	return []pgfake.Row{
		pgfake.JSON("zeta", `{"variations":{"on":true},"targeting":[{"query":"key eq \"x\"","variation":"on"}]}`),
		pgfake.JSON("alpha", `{"percentage":12.5,"count":3,"off":false}`),
	}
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

// guarded is the statement of a read: the columns and the relation are quoted names, where is "" or the quoted flag set
// column.
func guarded(name, config, relation, where string) string {
	size := "octet_length(" + config + "::text) > $1::bigint"
	sql := "SELECT " + name + ", CASE WHEN " + size + " THEN NULL ELSE " + config + " END, " + size + " FROM " + relation

	if where != "" {
		sql += " WHERE " + where + " = $2"
	}

	return sql
}

func sprintf(verb string, value any) string { return strings.TrimSpace(fmt.Sprintf(verb, value)) }

// lastLine is the last line of a log text.
func lastLine(text string) string {
	lines := strings.Split(strings.TrimRight(text, "\n"), "\n")

	return lines[len(lines)-1]
}
