package microsoftteamsnotifier_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/notifier/microsoftteamsnotifier"
)

// A notification whose context has ended is not sent: the outgoing request carries the context, so a shutdown cancels
// a call in progress.
func TestNotifier_Notify_ContextEnded(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	n := &microsoftteamsnotifier.Notifier{MicrosoftTeamsWebhookURL: "https://example.webhook.office.com/hook"}
	diff := notifier.DiffCache{Added: map[string]flagdef.Flag{"flag": &flagdef.InternalFlag{}}}

	err := n.Notify(ctx, diff)

	require.Error(t, err)
	assert.ErrorIs(t, err, context.Canceled)
}
