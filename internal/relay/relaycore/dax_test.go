package relaycore_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"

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
	synctest.Test(t, func(t *testing.T) {
		fix := newFixture(t)
		logs := &syncBuffer{}
		fix.deps.Logger = quietLogs(logs)
		fix.deps.SegmentKinds = []segmentstore.Kind{daxKind{}}

		doc := strings.Replace(fileDoc(fix.dir, ""), "connections:\n",
			"connections:\n  ddb: {type: dynamodb, region: us-east-1, daxEndpoint: \"dax://cluster.test:8111\"}\n", 1)

		fix.start(t, parse(t, doc, fix.opts), fix.deps)
		fix.settle(t)
		fix.awaitGeneration(t, 1)

		for range 3 {
			fix.poll(t)
		}

		assert.Equal(t, `msg="daxEndpoint is set but no dynamic segment uses this connection" connection=ddb`,
			linesOf(logs, "daxEndpoint"))
		assert.Equal(t, []segmentstore.ConnectionState{{
			Name: "ddb", Kind: "dynamodb", State: "idle",
			Accelerator: &segment.AcceleratorStatus{Configured: true, State: segment.AcceleratorIdle},
		}}, fix.core.Status().Segments.Stores)
	})
}
