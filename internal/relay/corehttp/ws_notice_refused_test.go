package corehttp_test

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	noticeSegment = "noticecrowd"
	noticeRule    = `targetingKey in segment("` + noticeSegment + `")`
	// noticeRefused is what the refused form of a flag carries in its metadata.
	noticeRefused = `semaphore_in_process_refused`
	// noticePlainRule is the text of the query of a rule that names no segment.
	noticePlainRule = `tier eq`
	noticeWait      = 30 * time.Second
	noticeFrames    = 16
)

// noticeFlag is a flag document for the rows of the change notice: the variation values tell the versions apart.
func noticeFlag(key, value, rule string) string {
	flag := key + ":\n  variations: {on: " + value + ", off: other}\n"
	if rule != "" {
		flag += "  targeting:\n    - {name: members, query: '" + rule + "', variation: on}\n"
	}

	return flag + "  defaultRule: {name: default, variation: off}\n"
}

// noticeSide is one side of an updated flag in the notice.
type noticeSide struct {
	Old jsontext.Value `json:"old_value"`
	New jsontext.Value `json:"new_value"`
}

type noticeFrame struct {
	Added   map[string]jsontext.Value `json:"added"`
	Deleted map[string]jsontext.Value `json:"deleted"`
	Updated map[string]noticeSide     `json:"updated"`
}

// With server.inProcessEvaluation on, the websocket change notice carries the flags as the configuration route serves
// them: a flag whose rules name a segment in its refused form on both sides, no rule text and no segment name in the
// frame, and the other flags with their full body. A flag that gains or loses a segment rule is updated, with the
// refused form on the side that has the rule.
func TestE2E_WebsocketNoticeRefusesSegmentFlags(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		before, after string
		wantOld       string
		wantNew       string
		wantOldAbsent string
		wantNewAbsent string
		wantPlainFull bool
		// wantAsConfiguration says that the new side is the body of the configuration route (a refused flag): a flag that
		// uses no segment is shown as loaded in the notice, as GO Feature Flag does, and the route adds defaults to it
		wantAsConfiguration bool
		wantNoticeKeys      []string
	}{
		{
			name:                "a segment flag that changes is refused on both sides, a plain flag keeps its body",
			before:              noticeFlag("seg", "v1", noticeRule) + noticeFlag("plain", "v1", `tier eq "vip"`),
			after:               noticeFlag("seg", "v2", noticeRule) + noticeFlag("plain", "v2", `tier eq "vip"`),
			wantOld:             noticeRefused,
			wantNew:             noticeRefused,
			wantOldAbsent:       "targeting",
			wantNewAbsent:       "targeting",
			wantPlainFull:       true,
			wantAsConfiguration: true,
			wantNoticeKeys:      []string{"plain", "seg"},
		},
		{
			name:                "a flag that gains a segment rule is updated, the new side is refused",
			before:              noticeFlag("seg", "v1", `tier eq "vip"`),
			after:               noticeFlag("seg", "v1", noticeRule),
			wantOld:             noticePlainRule,
			wantNew:             noticeRefused,
			wantOldAbsent:       noticeRefused,
			wantNewAbsent:       "targeting",
			wantAsConfiguration: true,
			wantNoticeKeys:      []string{"seg"},
		},
		{
			name:           "a flag that loses its segment rule is updated, the new side is full",
			before:         noticeFlag("seg", "v1", noticeRule),
			after:          noticeFlag("seg", "v1", `tier eq "vip"`),
			wantOld:        noticeRefused,
			wantNew:        noticePlainRule,
			wantOldAbsent:  "targeting",
			wantNewAbsent:  noticeRefused,
			wantNoticeKeys: []string{"seg"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2With(t, &v2Options{
				connections: deadConnection(t), cold: true, streamOpts: []stream.Option{stream.WithFlagDetails(true)},
			})
			rig.flags[compatFlagsObject] = []byte(tt.before)
			rig.segments = map[string][]byte{
				compatSegObject: []byte(segHeaderYAML + "  - name: " + noticeSegment + "\n    members: [alice]\n"),
			}
			rig.sets = []flagspec.FlagSet{{
				Name: setName, Sources: []string{compatFlagsObject}, SegmentSources: []string{compatSegObject},
				APIKeys: []string{tenantKey},
			}}

			rig.publish(t)
			rig.poll(t)

			frames := dialNotice(t, rig.url)

			rig.flags[compatFlagsObject] = []byte(tt.after)
			rig.publish(t)
			rig.poll(t)

			// the load of the first generation may still be told to the client that connected after it: that frame
			// adds the flags and updates none, the frame of the reload is the one that updates
			var (
				raw   []byte
				frame noticeFrame
			)

			deadline := time.After(noticeWait)

			for len(frame.Updated) == 0 {
				select {
				case raw = <-frames:
				case <-deadline:
					require.FailNow(t, "the change notice did not arrive")
				}

				frame = noticeFrame{}

				require.NoError(t, jsonv2.Unmarshal(raw, &frame, jsonkit.Lenient()))
			}

			assert.Empty(t, frame.Added)
			assert.Empty(t, frame.Deleted)

			keys := make([]string, 0, len(frame.Updated))
			for key := range frame.Updated {
				keys = append(keys, key)
			}

			assert.ElementsMatch(t, tt.wantNoticeKeys, keys)

			seg := frame.Updated["seg"]
			assert.Contains(t, string(seg.Old), tt.wantOld)
			assert.Contains(t, string(seg.New), tt.wantNew)
			assert.NotContains(t, string(seg.Old), tt.wantOldAbsent)
			assert.NotContains(t, string(seg.New), tt.wantNewAbsent)

			if tt.wantPlainFull {
				plain := frame.Updated["plain"]
				assert.Contains(t, string(plain.Old), noticePlainRule)
				assert.Contains(t, string(plain.New), noticePlainRule)
				assert.NotContains(t, string(plain.New), noticeRefused)
			}

			if strings.Contains(tt.after, noticeSegment) {
				// no rule text and no segment name anywhere in the frame
				assert.NotContains(t, string(raw), "segment(")
				assert.NotContains(t, string(raw), noticeSegment)
			}

			if tt.wantAsConfiguration {
				assertNoticeMatchesConfiguration(t, rig, "seg", seg.New)
			}
		})
	}
}

// assertNoticeMatchesConfiguration checks that the flag of the notice is the flag the configuration route serves, but
// for the fields that only the route adds to a flag that uses segments.
func assertNoticeMatchesConfiguration(t *testing.T, rig *v2, key string, notice jsontext.Value) {
	t.Helper()

	code, _, body := do(t, http.MethodPost, rig.url+pathConfig, `{}`, keyHeader(tenantKey))
	require.Equal(t, http.StatusOK, code, string(body))

	var got struct {
		Flags map[string]map[string]any `json:"flags"`
	}

	require.NoError(t, jsonv2.Unmarshal(body, &got, jsonkit.Lenient()))

	served, ok := got.Flags[key]
	require.True(t, ok, "the configuration has the flag")

	delete(served, "segments")
	delete(served, "requiresServerEvaluation")

	var shown map[string]any

	require.NoError(t, jsonv2.Unmarshal(notice, &shown, jsonkit.Lenient()))
	assert.Equal(t, served, shown)
}

// dialNotice opens the websocket of the flag set and returns what it receives, frame by frame.
func dialNotice(t *testing.T, base string) <-chan []byte {
	t.Helper()

	target := "ws" + strings.TrimPrefix(base, "http") + "/stream/v1/ws/flag/change?apiKey=" + tenantKey

	conn, resp, err := (&websocket.Dialer{}).DialContext(t.Context(), target, nil)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	t.Cleanup(func() { _ = conn.Close() })

	frames := make(chan []byte, noticeFrames)

	go func() {
		for {
			_, data, readErr := conn.ReadMessage()
			if readErr != nil {
				return
			}

			select {
			case frames <- data:
			default:
			}
		}
	}()

	return frames
}
