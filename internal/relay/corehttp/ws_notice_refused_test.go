package corehttp_test

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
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
	noticeAdded   = "added"
	noticeDeleted = "deleted"
	noticeSegment = "noticecrowd"
	noticeRule    = `targetingKey in segment("` + noticeSegment + `")`
	// noticeRefused is what the refused form of a flag carries in its metadata.
	noticeRefused = `semaphore_in_process_refused`
	// noticePlainRule is the text of the query of a rule that names no segment.
	noticePlainRule = `tier eq`
	noticeWait      = 30 * time.Second
	noticeFrames    = 16
	noticePlainKey  = "nosegment"
	noticeSegKey    = "withsegment"
	noticeRuleField = "targeting"
)

// noticeSide is one side of an updated flag in the notice.
type noticeSide map[string]jsontext.Value

type noticeFrame struct {
	Added   map[string]jsontext.Value `json:"added"`
	Deleted map[string]jsontext.Value `json:"deleted"`
	Updated map[string]noticeSide     `json:"updated"`
}

// noticeFlag is a flag document for the rows of the change notice: the variation values tell the versions apart.
func noticeFlag(key, value, rule string) string {
	flag := key + ":\n  variations: {on: " + value + ", off: other}\n"
	if rule != "" {
		flag += "  targeting:\n    - {name: members, query: '" + rule + "', variation: on}\n"
	}

	return flag + "  defaultRule: {name: default, variation: off}\n"
}

// noticeSteppedFlag is noticeFlag with a scheduled step that is already due and sets what the configuration route
// shows as it is stored: the version, the metadata and the tracking of events. The route encodes the stored flag, so a
// notice that showed the flag as served at the date would differ in these three.
func noticeSteppedFlag(key, value, rule string) string {
	return noticeFlag(key, value, rule) +
		"  version: stored\n  metadata: {origin: stored}\n  trackEvents: true\n" +
		"  scheduledRollout:\n    - date: 2025-06-14T12:00:00Z\n      version: stepped\n" +
		"      metadata: {origin: stepped}\n      trackEvents: false\n"
}

// The segment holds a member with a quote, which cannot be written into a rule: its flags are refused, not inlined.
// With server.inProcessEvaluation on, the websocket change notice carries the flags as the configuration route serves
// them: a flag whose rules name a segment in its refused form on both sides, no rule text and no segment name in the
// frame, and the other flags with their full body. A flag that gains or loses a segment rule is updated, with the
// refused form on the side that has the rule.
func TestE2E_WebsocketNoticeRefusesSegmentFlags(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		before, after  string
		wantOld        string
		wantNew        string
		wantOldAbsent  string
		wantNewAbsent  string
		wantNoticeKeys []string
		wantPlainFull  bool
		// wantAsConfiguration says that the new side is the body of the configuration route (a refused flag): a flag
		// that uses no segment is shown as loaded in the notice, as GO Feature Flag does, and the route adds defaults
		wantAsConfiguration bool
	}{
		{
			name: "a segment flag that changes is refused on both sides, a plain flag keeps its body",
			before: noticeFlag(noticeSegKey, "v1", noticeRule) +
				noticeFlag(noticePlainKey, "v1", `tier eq "vip"`),
			after: noticeFlag(noticeSegKey, "v2", noticeRule) +
				noticeFlag(noticePlainKey, "v2", `tier eq "vip"`),
			wantOld:             noticeRefused,
			wantNew:             noticeRefused,
			wantOldAbsent:       noticeRuleField,
			wantNewAbsent:       noticeRuleField,
			wantPlainFull:       true,
			wantAsConfiguration: true,
			wantNoticeKeys:      []string{noticePlainKey, noticeSegKey},
		},
		{
			name:                "a segment flag with a due scheduled step shows the stored version, metadata and tracking",
			before:              noticeSteppedFlag(noticeSegKey, "v1", noticeRule),
			after:               noticeSteppedFlag(noticeSegKey, "v2", noticeRule),
			wantOld:             noticeRefused,
			wantNew:             noticeRefused,
			wantOldAbsent:       "stepped",
			wantNewAbsent:       "stepped",
			wantAsConfiguration: true,
			wantNoticeKeys:      []string{noticeSegKey},
		},
		{
			name:                "a flag that gains a segment rule is updated, the new side is refused",
			before:              noticeFlag(noticeSegKey, "v1", `tier eq "vip"`),
			after:               noticeFlag(noticeSegKey, "v1", noticeRule),
			wantOld:             noticePlainRule,
			wantNew:             noticeRefused,
			wantOldAbsent:       noticeRefused,
			wantNewAbsent:       noticeRuleField,
			wantAsConfiguration: true,
			wantNoticeKeys:      []string{noticeSegKey},
		},
		{
			name:           "a flag that loses its segment rule is updated, the new side is full",
			before:         noticeFlag(noticeSegKey, "v1", noticeRule),
			after:          noticeFlag(noticeSegKey, "v1", `tier eq "vip"`),
			wantOld:        noticeRefused,
			wantNew:        noticePlainRule,
			wantOldAbsent:  noticeRuleField,
			wantNewAbsent:  noticeRefused,
			wantNoticeKeys: []string{noticeSegKey},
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
				compatSegObject: []byte(
					segHeaderYAML + "  - name: " + noticeSegment + "\n    members: [alice, 'say \"hi\"']\n",
				),
			}
			rig.sets = []flagspec.FlagSet{{
				Name: setName, Sources: []string{compatFlagsObject}, SegmentSources: []string{compatSegObject},
				APIKeys: []string{tenantKey},
			}}

			rig.publish(t)
			rig.poll(t)

			frames := dialNotice(t, rig)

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

				require.NoError(t, json.Unmarshal(raw, &frame, jsonkit.Lenient()))
			}

			assert.Empty(t, frame.Added)
			assert.Empty(t, frame.Deleted)

			keys := make([]string, 0, len(frame.Updated))
			for key := range frame.Updated {
				keys = append(keys, key)
			}

			assert.ElementsMatch(t, tt.wantNoticeKeys, keys)

			seg := frame.Updated[noticeSegKey]
			assert.Contains(t, string(seg["old_value"]), tt.wantOld)
			assert.Contains(t, string(seg["new_value"]), tt.wantNew)
			assert.NotContains(t, string(seg["old_value"]), tt.wantOldAbsent)
			assert.NotContains(t, string(seg["new_value"]), tt.wantNewAbsent)

			if tt.wantPlainFull {
				plain := frame.Updated[noticePlainKey]
				assert.Contains(t, string(plain["old_value"]), noticePlainRule)
				assert.Contains(t, string(plain["new_value"]), noticePlainRule)
				assert.NotContains(t, string(plain["new_value"]), noticeRefused)
			}

			if strings.Contains(tt.after, noticeSegment) {
				// no rule text and no segment name anywhere in the frame
				assert.NotContains(t, string(raw), "segment(")
				assert.NotContains(t, string(raw), noticeSegment)
			}

			if tt.wantAsConfiguration {
				assertNoticeMatchesConfiguration(t, rig, noticeSegKey, seg["new_value"])
			}
		})
	}
}

// assertNoticeMatchesConfiguration checks that the flag of the notice and the flag the configuration route serves
// agree as decoded values, but for the fields that only the route adds to a flag that uses segments (`segments` and
// `requiresServerEvaluation` are fields of this relay's route, GO Feature Flag sends neither, and its notice carries
// the flag body only). The two bodies are not byte for byte equal.
func assertNoticeMatchesConfiguration(t *testing.T, rig *v2, key string, notice jsontext.Value) {
	t.Helper()

	code, _, body := do(t, http.MethodPost, rig.url+pathConfig, `{}`, keyHeader(tenantKey))
	require.Equal(t, http.StatusOK, code, string(body))

	var got struct {
		Flags map[string]map[string]any `json:"flags"`
	}

	require.NoError(t, json.Unmarshal(body, &got, jsonkit.Lenient()))

	served, ok := got.Flags[key]
	require.True(t, ok, "the configuration has the flag")

	delete(served, "segments")
	delete(served, "requiresServerEvaluation")

	var shown map[string]any

	require.NoError(t, json.Unmarshal(notice, &shown, jsonkit.Lenient()))
	assert.Equal(t, served, shown)
}

// dialNotice opens the websocket of the flag set and returns what it receives, frame by frame. It returns when the
// relay has registered the client (the handler registers it after the handshake): a change that is published before
// is not told to it. It starts when the websocket lane has handed the change of the first generation to the service:
// a change that still waits in the engine or in the lane when the next generation comes is merged with it, and the
// client gets one frame that adds the flags with the new content, not the frame of the first generation and the frame
// of the update. The rig has no other client.
func dialNotice(t *testing.T, rig *v2) <-chan []byte {
	t.Helper()

	target := "ws" + strings.TrimPrefix(rig.url, "http") + "/stream/v1/ws/flag/change?apiKey=" + tenantKey

	require.Eventually(t, func() bool {
		return rig.streams.Sent(stream.TransportWebsocket) == 1
	}, noticeWait, time.Millisecond, "the websocket lane hands the change of the first generation to the service")

	conn, resp, err := (&websocket.Dialer{}).DialContext(t.Context(), target, nil)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = conn.Close() })

	// registered is not enough: a change published before the client got its baseline is older than the state that
	// the baseline stands for, and is not sent to it
	require.Eventually(t, func() bool {
		return rig.streams.Stats().Registered[stream.TransportWebsocket] == 1 && rig.streams.WebsocketStats().Held == 0
	}, noticeWait, time.Millisecond, "the relay registers the client and gives it its baseline")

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

// A flag set with no segment source has no segment signature, but the configuration route still refuses a flag whose
// rules name a segment (the name cannot be resolved). The notice follows the same fact: every side of such a flag is in
// its refused form, added, deleted and both sides of an update, and the frames hold no rule text and no segment name.
func TestE2E_WebsocketNoticeRefusesSegmentFlagsWithoutSource(t *testing.T) {
	t.Parallel()

	plain := noticeFlag(noticePlainKey, "v1", `tier eq "vip"`)

	tests := []struct {
		name          string
		before, after string
		// wantIn is the part of the frame that holds the flag: added, deleted or updated
		wantIn string
		// wantOldRefused says that the old side of an update is refused (a flag that has the rule before)
		wantOldRefused bool
		wantNewRefused bool
	}{
		{
			name:           "a flag that is added is refused",
			before:         plain,
			after:          plain + noticeFlag(noticeSegKey, "v1", noticeRule),
			wantIn:         noticeAdded,
			wantNewRefused: true,
		},
		{
			name:           "a flag that is deleted is refused",
			before:         plain + noticeFlag(noticeSegKey, "v1", noticeRule),
			after:          plain,
			wantIn:         noticeDeleted,
			wantOldRefused: true,
		},
		{
			name:           "both sides of an updated flag are refused",
			before:         plain + noticeFlag(noticeSegKey, "v1", noticeRule),
			after:          plain + noticeFlag(noticeSegKey, "v2", noticeRule),
			wantIn:         "updated",
			wantOldRefused: true,
			wantNewRefused: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2With(t, &v2Options{
				connections: deadConnection(t), cold: true, streamOpts: []stream.Option{stream.WithFlagDetails(true)},
			})
			rig.flags[compatFlagsObject] = []byte(tt.before)
			rig.sets = []flagspec.FlagSet{{
				Name: setName, Sources: []string{compatFlagsObject}, APIKeys: []string{tenantKey},
			}}

			rig.publish(t)
			rig.poll(t)

			frames := dialNotice(t, rig)

			rig.flags[compatFlagsObject] = []byte(tt.after)
			rig.publish(t)
			rig.poll(t)

			raws, oldSide, newSide := awaitNoticeSides(t, frames, tt.wantIn)

			for _, raw := range raws {
				assert.NotContains(t, raw, "segment(")
				assert.NotContains(t, raw, noticeSegment)
			}

			if tt.wantOldRefused {
				assert.Contains(t, string(oldSide), noticeRefused)
				assert.NotContains(t, string(oldSide), noticeRuleField)
			}

			if tt.wantNewRefused {
				assert.Contains(t, string(newSide), noticeRefused)
				assert.NotContains(t, string(newSide), noticeRuleField)
				assertNoticeMatchesConfiguration(t, rig, noticeSegKey, newSide)
			}
		})
	}
}

// awaitNoticeSides reads frames until one holds the flag of the segment in the part wantIn (added, deleted or updated),
// and returns every frame read and the old and new side of the flag in it (a side that the part does not have is nil).
func awaitNoticeSides(t *testing.T, frames <-chan []byte, wantIn string) ([]string, jsontext.Value, jsontext.Value) {
	t.Helper()

	var raws []string

	deadline := time.After(noticeWait)

	for {
		select {
		case raw := <-frames:
			raws = append(raws, string(raw))

			var frame noticeFrame

			require.NoError(t, json.Unmarshal(raw, &frame, jsonkit.Lenient()))

			switch added, deleted, updated := frame.Added[noticeSegKey], frame.Deleted[noticeSegKey],
				frame.Updated[noticeSegKey]; {
			case wantIn == noticeAdded && added != nil:
				return raws, nil, added
			case wantIn == noticeDeleted && deleted != nil:
				return raws, deleted, nil
			case wantIn != noticeAdded && wantIn != noticeDeleted && updated != nil:
				return raws, updated["old_value"], updated["new_value"]
			}
		case <-deadline:
			require.FailNow(t, "the change notice did not arrive")
		}
	}
}
