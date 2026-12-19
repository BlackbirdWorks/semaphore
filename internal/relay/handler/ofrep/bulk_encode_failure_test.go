package ofrep_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testdata/mock"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// unencodableSet is a flag set that evaluates in order and holds one flag whose value the JSON encoder refuses, and
// that records the usage it is told of.
type unencodableSet struct {
	service.FlagSet

	usage [][]string
	mu    sync.Mutex
}

func (s *unencodableSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Ordered: s, Usage: s}
}

func (*unencodableSet) EachFlagState(
	_ context.Context, _ ffcontext.Context, _ []string, visit service.StateVisitor,
) {
	visit.Expect(1)
	visit.Visit("f", &flagstate.FlagState{
		Value:         make(chan int),
		Timestamp:     0,
		VariationType: "on",
		TrackEvents:   false,
		Failed:        false,
		ErrorCode:     "",
		ErrorDetails:  "",
		Reason:        flagdef.ReasonStatic,
		Metadata:      nil,
		SegmentStatus: 0,
	})
}

func (s *unencodableSet) CountUsageList(flagKeys []string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.usage = append(s.usage, flagKeys)
}

// A bulk request whose answer cannot be encoded is an error with nothing written, and it is counted as the request
// that was evaluated: the flags were evaluated, and the usage of the list is recorded.
func TestBulkEvaluationEncodeFailureIsCounted(t *testing.T) {
	t.Parallel()

	set := &unencodableSet{}
	ctrl := ofrep.NewOFREPEvaluate(&mock.Resolver{Set: set}, &metric.Metrics{}, ofrep.EventStream{}, runningGate(t))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, bulkPath,
		strings.NewReader(`{"context":{"targetingKey":"u"}}`))
	req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

	rec := httptest.NewRecorder()
	err := ctrl.BulkEvaluate(rec, req)

	require.Error(t, err)
	assert.Empty(t, rec.Body.String(), "nothing is written")
	assert.Equal(t, [][]string{nil}, set.usage, "the request is counted once")
}

func (*unencodableSet) CountUsage(string) bool { return false }
