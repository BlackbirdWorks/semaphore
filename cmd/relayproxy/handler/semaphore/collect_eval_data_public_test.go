package semaphore_test

import (
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	controller "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/semaphore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// publicFlagSet is a flag set that is the public one, or not, and that holds some flags.
type publicFlagSet struct {
	service.FlagSet

	flags    map[string]struct{}
	accepted int
	dropped  int
	tracked  int
	public   bool
	// full is a queue that refuses the tracking events.
	full bool
}

func (p *publicFlagSet) CollectTrackingEventData(*exporter.TrackingEvent) { p.tracked++ }

func (p *publicFlagSet) AcceptTrackingEventData(*exporter.TrackingEvent) bool {
	if p.full {
		return false
	}

	p.tracked++

	return true
}

func (p *publicFlagSet) IsPublic() bool { return p.public }

func (p *publicFlagSet) HasFlag(key string) bool {
	_, ok := p.flags[key]

	return ok
}

func (p *publicFlagSet) DropNotPublic(count int) { p.dropped += count }

func (p *publicFlagSet) AcceptEventData(*exporter.FeatureEvent) bool {
	p.accepted++

	return true
}

func (p *publicFlagSet) CollectEventData(*exporter.FeatureEvent) { p.accepted++ }

type publicResolver struct {
	service.FlagSetResolver

	set service.FlagSet
}

//nolint:ireturn // the seam of the HTTP layer
func (r publicResolver) FlagSet(string) (service.FlagSet, error) { return r.set, nil }

// The events of a caller of the public flag set are accepted for its flags only: the others are dropped and counted,
// and the answer counts only what was ingested. A flag set that is not the public one refuses nothing.
func TestCollectEvalData_PublicScope(t *testing.T) {
	t.Parallel()

	event := func(key string) string {
		return `{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1,"key":"` + key +
			`","variation":"v","value":true,"default":false}`
	}

	body := `{"meta":{"app":"x"},"events":[` + event(publicKey) + "," + event("private") + "," + event("nope") + `]}`

	tests := []struct {
		name         string
		public       bool
		wantIngested int
		wantAccepted int
		wantDropped  int
	}{
		{name: "the public flag set", public: true, wantIngested: 1, wantAccepted: 1, wantDropped: 2},
		{name: "a flag set with a key", public: false, wantIngested: 3, wantAccepted: 3, wantDropped: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := &publicFlagSet{flags: map[string]struct{}{publicKey: {}}, public: tt.public}
			ctrl := controller.NewCollectEvalData(
				publicResolver{set: set},
				&metric.Metrics{},
				controller.DefaultCollectorMaxEvents,
			)

			out, err := ctrl.Handle(context.Background(), &controller.CollectEvalDataInput{
				Request: controller.NewRequest("", protocol.MIMEApplicationJSON), RawBody: []byte(body),
			})
			require.NoError(t, err)

			assert.Equal(t, tt.wantIngested, out.Body.IngestedContentCount)
			assert.Equal(t, tt.wantAccepted, set.accepted)
			assert.Equal(t, tt.wantDropped, set.dropped)
		})
	}
}

// A tracking event has no flag key, so the public filter does not apply to it: a caller without a key (the public flag
// set) gets its tracking events to the exporters, as a caller with a key does, and they are counted as ingested. The
// feature events in the same batch are still kept to the public flags.
func TestCollectEvalData_PublicScopeTrackingEvents(t *testing.T) {
	t.Parallel()

	tracking := `{"kind":"tracking","contextKind":"user","userKey":"u","creationDate":1,` +
		`"key":"clicked","evaluationContext":{"targetingKey":"u"},"trackingEventDetails":{"value":1}}`
	private := `{"kind":"feature","contextKind":"user","userKey":"u","creationDate":1,"key":"private",` +
		`"variation":"v","value":true,"default":false}`

	badTracking := `{"kind":"tracking","creationDate":"bad"}`
	badFeature := `{"kind":"feature","creationDate":"bad","key":"private"}`
	millisTracking := `{"kind":"tracking","contextKind":"user","userKey":"u","creationDate":1700000000000,` +
		`"key":"clicked","evaluationContext":{"targetingKey":"u"},"trackingEventDetails":{"value":1}}`

	tests := []struct {
		name         string
		body         string
		public       bool
		full         bool
		wantIngested int
		wantTracked  int
		wantAccepted int
		wantDropped  int
		wantLines    int
		wantInvalid  int
		wantMillis   int
	}{
		{
			name: "the public flag set", body: `{"meta":{},"events":[` + tracking + `]}`, public: true,
			wantIngested: 1, wantTracked: 1, wantAccepted: 0, wantDropped: 0,
		},
		{
			name: "a flag set with a key", body: `{"meta":{},"events":[` + tracking + `]}`, public: false,
			wantIngested: 1, wantTracked: 1, wantAccepted: 0, wantDropped: 0,
		},
		{
			name: "the public flag set, a tracking event and an event of a private flag",
			body: `{"meta":{},"events":[` + tracking + `,` + private + `]}`, public: true,
			wantIngested: 1, wantTracked: 1, wantAccepted: 0, wantDropped: 1,
		},
		{
			name: "a full queue refuses the tracking events and they are not ingested",
			body: `{"meta":{},"events":[` + tracking + `,` + tracking + `]}`, public: true, full: true,
			wantIngested: 0, wantTracked: 0, wantAccepted: 0, wantDropped: 0,
		},
		{
			name: "many invalid tracking events log one line and are not ingested",
			body: `{"meta":{},"events":[` + strings.Repeat(badTracking+",", 49) + badTracking + `]}`, public: true,
			wantIngested: 0, wantTracked: 0, wantAccepted: 0, wantDropped: 0, wantLines: 1, wantInvalid: 50,
		},
		{
			name:         "invalid events of both kinds from a caller with a key log one line",
			body:         `{"meta":{},"events":[` + badTracking + `,` + badFeature + `,` + badTracking + `,` + tracking + `]}`,
			public:       false,
			wantIngested: 1,
			wantTracked:  1,
			wantAccepted: 0,
			wantDropped:  0,
			wantLines:    1,
			wantInvalid:  3,
		},
		{
			name: "creation dates in milliseconds log one line and the events are ingested",
			body: `{"meta":{},"events":[` + strings.Repeat(
				millisTracking+",",
				29,
			) + millisTracking + `]}`,
			public:       true,
			wantIngested: 30,
			wantTracked:  30,
			wantAccepted: 0,
			wantDropped:  0,
			wantLines:    1,
			wantMillis:   30,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			set := &publicFlagSet{flags: map[string]struct{}{}, public: tt.public, full: tt.full}
			ctrl := controller.NewCollectEvalData(
				publicResolver{set: set},
				&metric.Metrics{},
				controller.DefaultCollectorMaxEvents,
			)

			logger, logs := slogutil.NewObserver(slog.LevelDebug)
			out, err := ctrl.Handle(requestContext(t, logger, "req-1"), &controller.CollectEvalDataInput{
				Request: controller.NewRequest("", protocol.MIMEApplicationJSON), RawBody: []byte(tt.body),
			})
			require.NoError(t, err)

			assert.Equal(t, tt.wantIngested, out.Body.IngestedContentCount)
			assert.Equal(t, tt.wantTracked, set.tracked)
			assert.Equal(t, tt.wantAccepted, set.accepted)
			assert.Equal(t, tt.wantDropped, set.dropped)

			require.Len(t, logs.All(), tt.wantLines)

			for _, entry := range logs.All() {
				assert.Equal(t, slog.LevelDebug, entry.Level)
				assert.Equal(t, int64(tt.wantInvalid), entry.ContextMap()["invalid"])
				assert.Equal(t, int64(tt.wantMillis), entry.ContextMap()["creationDateInMilliseconds"])
				assert.NotContains(t, entry.Message, "bad", "nothing of the events is in the line")
			}
		})
	}
}

// Capabilities states what the stub has: nothing of the flag set it wraps.
func (p *publicFlagSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Public: p, Events: p}
}
