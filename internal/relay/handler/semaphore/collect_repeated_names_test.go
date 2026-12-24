package semaphore_test

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	controller "github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// keepingSet records the metadata and the value of the feature events it is handed.
type keepingSet struct {
	discardSet

	handed []string
}

func (s *keepingSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Events: s}
}

func (s *keepingSet) AcceptEventData(event *exporter.FeatureEvent) bool {
	s.handed = append(s.handed, fmt.Sprint(event.Metadata, event.Value))

	return true
}

func (*keepingSet) AcceptTrackingEventData(*exporter.TrackingEvent) bool { return true }

// A name written again in an object keeps the last value, except that two objects under it are merged, and two
// different JSON types under it (null aside) refuse the request; a whole member of an event is replaced, a "meta"
// object written again is merged, and a "meta" of null clears the earlier one.
func TestCollectEvalData_Handle_RepeatedNames(t *testing.T) {
	t.Parallel()

	const (
		two = `{"a":{"k1":1},"a":{"k2":2}}`
		one = `"value":1`
	)

	tests := []struct {
		name string
		meta string
		// members are the members of the event after its kind and key
		members string
		// want is the metadata and the value handed over, empty when the request is refused
		want     string
		wantCode int
	}{
		{name: "objects in metadata", members: `"metadata":` + two, want: "map[a:map[k1:1 k2:2]] <nil>"},
		{name: "objects in value", members: `"value":` + two, want: "map[] map[a:map[k1:1 k2:2]]"},
		{name: "objects in meta", meta: two, members: one, want: "map[a:map[k1:1 k2:2]] 1"},
		{
			name: "meta written again", meta: `{"a":{"k1":1}},"meta":{"a":{"k2":2}}`, members: one,
			want: "map[a:map[k1:1 k2:2]] 1",
		},
		{name: "scalars", members: `"value":{"a":1,"a":2}`, want: "map[] map[a:2]"},
		{name: "lists", members: `"value":{"a":[1,3],"a":[2]}`, want: "map[] map[a:[2]]"},
		{name: "an object then null", members: `"value":{"a":{"k1":1},"a":null}`, want: "map[] map[a:<nil>]"},
		{name: "an object then a number", members: `"value":{"a":{"k1":1},"a":2}`, wantCode: http.StatusBadRequest},
		{name: "a number then an object", members: `"value":{"a":1,"a":{"k2":2}}`, wantCode: http.StatusBadRequest},
		{name: "strings", members: `"value":{"a":"x","a":"y"}`, want: "map[] map[a:y]"},
		{name: "null then an object", members: `"value":{"a":null,"a":{"k1":1}}`, want: "map[] map[a:map[k1:1]]"},
		{name: "an object then a string", members: `"value":{"a":{"k":1},"a":"x"}`, wantCode: http.StatusBadRequest},
		{name: "a string then an object", members: `"value":{"a":"x","a":{"k":1}}`, wantCode: http.StatusBadRequest},
		{name: "an object then a list", members: `"value":{"a":{"k":1},"a":[1]}`, wantCode: http.StatusBadRequest},
		{name: "a list then an object", members: `"value":{"a":[1],"a":{"k":1}}`, wantCode: http.StatusBadRequest},
		{name: "a list then a number", members: `"value":{"a":[1],"a":2}`, wantCode: http.StatusBadRequest},
		{name: "a string then a number", members: `"value":{"a":"x","a":2}`, wantCode: http.StatusBadRequest},
		{
			name: "two types inside merged objects", members: `"value":{"a":{"k":1},"a":{"k":"x"}}`,
			wantCode: http.StatusBadRequest,
		},
		{
			name: "meta written again with two types", meta: `{"a":1},"meta":{"a":"x"}`, members: one,
			wantCode: http.StatusBadRequest,
		},
		{
			name: "meta an object then null", meta: `{"a":1},"meta":null`, members: `"metadata":{"own":1},"value":1`,
			want: "map[own:1] 1",
		},
		{name: "meta null then an object", meta: `null,"meta":{"a":1}`, members: one, want: "map[a:1] 1"},
		{name: "a whole member of the event", members: `"metadata":{"a":1},"metadata":{"b":2}`, want: "map[b:2] <nil>"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			body := `{"events":[{"kind":"feature","key":"f",` + tt.members + `}]}`
			if tt.meta != "" {
				body = `{"meta":` + tt.meta + `,` + body[1:]
			}

			set := &keepingSet{}
			ctrl := controller.NewCollectEvalData(publicResolver{set: set}, &metric.Metrics{}, 1)

			_, err := ctrl.Handle(t.Context(), &controller.CollectEvalDataInput{
				Request: controller.NewRequest("", protocol.MIMEApplicationJSON), RawBody: []byte(body),
			})

			if tt.wantCode != 0 {
				httpErr, ok := errors.AsType[*helper.HTTPError](err)
				require.True(t, ok)
				assert.Equal(t, tt.wantCode, httpErr.Code)
				assert.Empty(t, set.handed)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, []string{tt.want}, set.handed)
		})
	}
}
