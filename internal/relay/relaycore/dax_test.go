package relaycore_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

var errNoDial = errors.New("no cluster in this test")

// daxKind is the kind of the dynamodb connections with a cluster that no segment uses.
type daxKind struct{ memoryKind }

func (daxKind) Type() string { return bootstrap.TypeDynamoDB }

func (daxKind) Plan(*bootstrap.Connection, *segmentstore.Env) segmentstore.Plan {
	return segmentstore.Plan{
		Dial: func(context.Context) (segmentstore.Handle, error) { return nil, errNoDial },
		Accelerator: func() segment.AcceleratorStatus {
			return segment.AcceleratorStatus{Configured: true, State: segment.AcceleratorIdle}
		},
	}
}

// A daxEndpoint on a connection that no dynamic segment uses is accepted, with one warning at the first complete read
// that names the connection, and the state of the cluster is in /info.
func TestUnusedDAXEndpointIsWarnedOnce(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	opts := secretOptions(map[string]string{hookEnv: deadURL})
	deps, harness := newDeps(t, opts)

	var logs syncBuffer

	deps.Logger = slog.New(slog.NewJSONHandler(&logs, nil))
	deps.SegmentKinds = []segmentstore.Kind{daxKind{}}

	twoSets(t, filePut(t, dir)).publish()

	doc := strings.Replace(fileDoc(dir, ""), "connections:\n",
		"connections:\n  ddb: {type: dynamodb, region: us-east-1, daxEndpoint: \"dax://cluster.test:8111\"}\n", 1)

	harness.start(t, parse(t, doc, opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	for range 3 {
		harness.poll(t)
	}

	assert.Equal(t, 1, strings.Count(logs.String(), "daxEndpoint is set but no dynamic segment uses this connection"))
	assert.Contains(t, logs.String(), `"connection":"ddb"`)

	var found bool

	for _, store := range harness.core.Status().Segments.Stores {
		if store.Name == "ddb" {
			found = true

			require.NotNil(t, store.Accelerator)
			assert.True(t, store.Accelerator.Configured)
			assert.Equal(t, segment.AcceleratorIdle, store.Accelerator.State)
		}
	}

	assert.True(t, found, "the connection is in /info")
}
