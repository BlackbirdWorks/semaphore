package ofrep_test

import (
	"context"
	"fmt"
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
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// unencodableSet is a flag set that evaluates in order and holds one flag whose value the JSON encoder refuses, and
// that records the usage it is told of.
type unencodableSet struct {
	service.FlagSet

	usage [][]string
	// flags is how many flags the set evaluates, bad is the index of the one that can not be encoded.
	flags, bad int
	mu         sync.Mutex
}

func (s *unencodableSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Ordered: s, Usage: s}
}

func (s *unencodableSet) EachFlagState(
	_ context.Context, _ ffcontext.Context, _ []string, visit service.StateVisitor,
) {
	visit.Expect(s.flags)

	for i := range s.flags {
		var value any = true
		if i == s.bad {
			value = make(chan int)
		}

		visit.Visit(fmt.Sprintf("f%d", i), &flagstate.FlagState{
			Value:         value,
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
}

func (s *unencodableSet) CountUsageList(flagKeys []string) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.usage = append(s.usage, flagKeys)
}

// A bulk request whose answer cannot be encoded is an error with nothing written, and it is counted as the request
// that was evaluated: the flags were evaluated, and the usage of the list is recorded, whichever flag of the answer
// is the one that fails.
func TestBulkEvaluationEncodeFailureIsCounted(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		flags, bad int
	}{
		{name: "the only flag", flags: 1, bad: 0},
		{name: "the first of several", flags: 3, bad: 0},
		{name: "a later one of several", flags: 3, bad: 1},
		{name: "the last of several", flags: 3, bad: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := &unencodableSet{flags: tt.flags, bad: tt.bad}
			ctrl := ofrep.NewOFREPEvaluate(
				&relaymock.Resolver{Set: set}, &metric.Metrics{}, ofrep.EventStream{}, runningGate(t))

			req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, bulkPath,
				strings.NewReader(`{"context":{"targetingKey":"u"}}`))
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

			rec := httptest.NewRecorder()
			err := ctrl.BulkEvaluate(rec, req)

			require.Error(t, err)
			assert.Empty(t, rec.Body.String(), "nothing is written")
			assert.Equal(t, [][]string{nil}, set.usage, "the request is counted once")
		})
	}
}

func (*unencodableSet) CountUsage(string) bool { return false }
