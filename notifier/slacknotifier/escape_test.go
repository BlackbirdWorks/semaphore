package slacknotifier_test

import (
	jsonv2 "encoding/json/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/notifier/slacknotifier"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
)

// What an operator or an author of a flag controls (the hostname, the key of a flag, the name that updated it) reaches
// Slack escaped for its format: no link, mention or entity can be made out of it.
func TestNotifier_Notify_EscapesTitlesAndHostname(t *testing.T) {
	t.Parallel()

	const hostile = "<!channel> & <https://example.test|click>"

	const escaped = "&lt;!channel&gt; &amp; &lt;https://example.test|click&gt;"

	flagBy := func(by string) *flagdef.InternalFlag {
		return &flagdef.InternalFlag{Metadata: &map[string]any{notifier.UpdatedByMetadataKey: by}}
	}

	tests := []struct {
		name       string
		hostname   string
		diff       notifier.DiffCache
		wantText   string
		wantTitles []string
	}{
		{
			name:     "hostname",
			hostname: hostile,
			diff:     notifier.DiffCache{Deleted: map[string]flagdef.Flag{"f": &flagdef.InternalFlag{}}},
			wantText: "Changes detected in your feature flag file on: *" + escaped + "*",
		},
		{
			name:       "key of a deleted flag",
			diff:       notifier.DiffCache{Deleted: map[string]flagdef.Flag{"<!here>": &flagdef.InternalFlag{}}},
			wantTitles: []string{"❌ Flag \"&lt;!here&gt;\" deleted"},
		},
		{
			name: "key and updater of an added flag",
			diff: notifier.DiffCache{Added: map[string]flagdef.Flag{"<!here>": flagBy(hostile)}},
			wantTitles: []string{
				"🆕 Flag \"&lt;!here&gt;\" created",
			},
		},
		{
			name: "key and updater of an updated flag",
			diff: notifier.DiffCache{Updated: map[string]notifier.DiffUpdated{
				"<!here>": {Before: &flagdef.InternalFlag{}, After: flagBy(hostile)},
			}},
			wantTitles: []string{"✏️ Flag \"&lt;!here&gt;\" updated"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := httpsink.New(t, 200)
			c := slacknotifier.Notifier{SlackWebhookURL: sink.URL, Hostname: tt.hostname}

			if c.Hostname == "" {
				c.Hostname = "host"
			}

			require.NoError(t, c.Notify(t.Context(), tt.diff))

			reqs := sink.Requests()
			require.Len(t, reqs, 1)

			var message struct {
				Text        string `json:"text"`
				Attachments []struct {
					Title string `json:"title"`
				} `json:"attachments"`
			}

			require.NoError(t, jsonv2.Unmarshal([]byte(reqs[0].Body), &message))

			if tt.wantText != "" {
				assert.Equal(t, tt.wantText, message.Text)
			}

			for i, want := range tt.wantTitles {
				require.Greater(t, len(message.Attachments), i)
				assert.Contains(t, message.Attachments[i].Title, want)
				assert.NotContains(t, message.Attachments[i].Title, "<")
				assert.NotContains(t, message.Attachments[i].Title, ">")
			}
		})
	}
}
