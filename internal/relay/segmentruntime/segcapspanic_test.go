package segmentruntime_test

import (
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// bombProvider is a provider whose Capabilities panics once armed: the build of the binding asks for them first, a
// later pass asks for them again to tell if the connection is down.
type bombProvider struct {
	*segmenttest.MemorySource

	armed *atomic.Bool
}

func (p bombProvider) Capabilities() segment.Capabilities {
	if p.armed.Load() {
		panic("capabilities crashed")
	}

	return p.MemorySource.Capabilities()
}

type bombBinder struct {
	source *segmenttest.MemorySource
	armed  *atomic.Bool
}

func (b bombBinder) Bind(string, []segmentruntime.BoundDefinition) (*segmentruntime.Binding, error) {
	return &segmentruntime.Binding{
		Provider: bombProvider{MemorySource: b.source, armed: b.armed}, Versioner: b.source, Source: b.source,
	}, nil
}

// A provider whose Capabilities panics while a pass reports its failure is a failed connection, not a crash of the
// relay: the pass goroutine has no other recovery, and a panic there ends the process.
func TestRunVersions_capabilitiesPanicInPass(t *testing.T) {
	t.Parallel()

	armed := &atomic.Bool{}
	doc := audienceDoc() + "  - name: lk\n    connection: audiences\n    mode: lookup\n"
	bind := func(source *segmenttest.MemorySource) segmentruntime.Binder {
		return bombBinder{source: source, armed: armed}
	}
	rig := startRigWith(t.Context(), t, doc, tracing.Providers{}, bind)

	armed.Store(true)
	rig.source.Fail(segmenttest.OpVersion, errStoreDown)
	rig.tick.tick(t, 1)

	assert.ElementsMatch(t, []string{reportError, reportDown}, rig.drained())
}
