package discordnotifier_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/notifier/discordnotifier"
	"github.com/blackbirdworks/semaphore/testhelpers/connreuse"
)

// Two notifications that the server refuses share one connection: the body of the answer is read before the close.
func TestNotifier_RefusedAnswerKeepsTheConnection(t *testing.T) {
	t.Parallel()

	target, accepted := connreuse.Server(t, http.StatusInternalServerError, connreuse.Body(48<<10))
	hook := &discordnotifier.Notifier{DiscordWebhookURL: target}

	for range 2 {
		require.Error(t, hook.Notify(t.Context(), notifier.DiffCache{}))
	}

	assert.Equal(t, int64(1), accepted())
}
