package events_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/events"
)

// holdingService is a DynamoDB endpoint that sends the headers of every answer at once and holds the body until the
// client leaves: the per-attempt header timeout of the connection never fires, so only a bound on the whole read can
// end it.
func holdingService(t *testing.T) *httptest.Server {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		w.WriteHeader(http.StatusOK)
		assert.NoError(t, http.NewResponseController(w).Flush())

		<-r.Context().Done()
	}))

	t.Cleanup(srv.Close)

	return srv
}

// The request timeout of the connection bounds every read of the usage reader that the relay builds: a service that
// holds the answer ends the read with the deadline class once the timeout is over (the caller's context is only
// cancelled much later, and ends it with the cancel class), so a reader that was built with no bound fails this test.
func TestBuilder_DynamoDBUsageReader_ReadTimeout(t *testing.T) {
	t.Parallel()

	srv := holdingService(t)
	body := strings.Replace(dynamoConnections, "http://127.0.0.1:1", srv.URL, 1)

	cfg, opts := parseDoc(t, body+"exporters:\n  e: {kind: dynamodb, connection: ddb, eventType: usage}\n", dynamoEnv())

	built, err := events.Builder{Factory: connectionFactory(t, cfg, opts), Secrets: opts}.
		Exporters(t.Context(), events.SpecsFrom(cfg))
	require.NoError(t, err)
	require.NotNil(t, built[0].Usage)

	// no bound on the connection's own wait for headers can end this read: the headers are there at once
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	time.AfterFunc(20*time.Second, cancel)

	reader, closer, err := built[0].Usage.Open(ctx)
	require.NoError(t, err)

	defer func() { assert.NoError(t, closer.Close()) }()

	// the connection of the document sets timeouts.request to 1s
	_, readErr := reader.LastUsed(ctx, "s", nil)
	require.ErrorIs(t, readErr, context.DeadlineExceeded, "the read waited for the service")
	require.NoError(t, ctx.Err(), "the bound of the connection ended it, not the caller")
}
