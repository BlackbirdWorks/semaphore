package relaycore_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/aws/aws-dax-go-v2/dax"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/connection"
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

// A DAX client build that never returns takes only what is left of the shutdown bound, and last: the steps before it
// (the segment stores among them) run with a context that is still alive, so a hung build never makes them fail.
func TestShutdownHungDAXBuildCostsTheLastStepOnly(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const bound = 10 * time.Second

		dir := t.TempDir()
		put := filePut(t, dir)
		put("flags/a.yaml", flagsYAML(1))
		put("segments/s.yaml", []byte("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n"+
			"  - name: beta\n    connection: ddb\n    mode: lookup\n"))

		doc := "version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\n" +
			"  ddb: {type: dynamodb, region: us-east-1, endpoint: \"http://127.0.0.1:1\", " +
			"daxEndpoint: \"dax://cluster.test:8111\", " +
			"credentials: {type: static, accessKeyId: {fromEnv: AK}, secretAccessKey: {fromEnv: SK}}}\n" +
			"flags:\n  sources:\n    - {connection: src, key: flags/a.yaml}\n" +
			"  segments:\n    - {connection: src, key: segments/s.yaml}\n" +
			"flagSets:\n  jitter: 0\nexporters:\n  tracked: {kind: log}\n"

		opts := secretOptions(map[string]string{"AK": "a", "SK": "b"})
		deps, harness := newDepsIn(t, opts, true)

		logs := &syncBuffer{}
		deps.Logger = quietLogs(logs)

		building, release := make(chan struct{}, 1), make(chan struct{})

		deps.Connection = append(deps.Connection, connection.WithDAXDialer(
			func(*dax.Config) (connection.DAXBackend, error) {
				building <- struct{}{}

				<-release // the dialer ignores its context

				return nil, errNoDial
			}))

		harness.start(t, parse(t, doc, opts), deps)
		harness.settle(t)
		harness.awaitGeneration(t, 1)

		select {
		case <-building:
		case <-time.After(time.Minute):
			require.FailNow(t, "the DAX build did not start")
		}

		ctx, cancel := context.WithTimeout(t.Context(), bound)
		defer cancel()

		begin := time.Now()

		harness.cancel()

		err := harness.core.Shutdown(ctx)
		elapsed := time.Since(begin)

		close(release)

		require.NoError(t, err)
		assert.LessOrEqual(t, elapsed, bound)
		assert.Empty(t, linesOf(logs, "close the segment stores"), "the segment stores were closed with a live context")
		assert.NotEmpty(t, linesOf(logs, "wait for the DAX client builds"), "the wait for the build ran and gave up")
	})
}
