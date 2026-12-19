package relayapp_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The websocket stream tells the definition of a changed flag (targeting rules, variations) only when the relay serves
// definitions anyway (server.inProcessEvaluation); otherwise it names the flags that changed and nothing more.
func TestRunWebsocketDetailsFollowInProcessEvaluation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		wantContains  string
		wantNotInBody string
		inProcess     bool
	}{
		{name: "in-process evaluation off: names only", wantContains: `"updated":{"f":{}}`, wantNotInBody: `"v":2`},
		{name: "in-process evaluation on: definitions", inProcess: true, wantContains: `"v":2`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := startRelay(t, &rigOptions{inProcess: tt.inProcess})
			rig.awaitGeneration(1)

			socket := dialWebsocket(t, rig.url, tenantKey)

			rig.store.publishDocs(
				keyedSets(tenantKey),
				map[string]string{flagsObject: flagYAML(2), otherFlags: flagYAML(10)},
			)
			rig.poll()

			var msg string

			select {
			case msg = <-socket.events:
			case <-time.After(waitBound):
				require.FailNow(t, "the change did not arrive")
			}

			assert.Contains(t, msg, tt.wantContains)

			if tt.wantNotInBody != "" {
				assert.NotContains(t, msg, tt.wantNotInBody)
			}
		})
	}
}
