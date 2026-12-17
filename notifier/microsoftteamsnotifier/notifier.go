package microsoftteamsnotifier

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"

	goteamsnotify "github.com/atc0005/go-teams-notify/v2"
	"github.com/atc0005/go-teams-notify/v2/adaptivecard"

	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

var errNoWebhookURL = errors.New("error: (Microsoft Teams Notifier) invalid notifier configuration, no " +
	"MicrosoftTeamsWebhookURL provided for the microsoft teams notifier")

var _ notifier.Notifier = &Notifier{}

// Notifier is the component in charge of sending flag changes to Microsoft Teams.
type Notifier struct {
	teamsClient *goteamsnotify.TeamsClient
	// mu guards teamsClient: the notifier is called from several goroutines.
	mu sync.Mutex
	// HTTPClient sends the requests; nil uses the default client of the Teams library. It lets a caller set the
	// transport (a proxy, a certificate store) or, in a test, serve the webhook without a network.
	HTTPClient               *http.Client
	MicrosoftTeamsWebhookURL string
	// Hostname is the name of the machine that the message tells the changes were seen on; the relay gives it once
	// at its start. Empty is the name that the operating system gives to the machine.
	Hostname string
}

// Notify is the notifying all the changes to the notifier.
func (c *Notifier) Notify(ctx context.Context, diff notifier.DiffCache) error {
	if c.MicrosoftTeamsWebhookURL == "" {
		return errNoWebhookURL
	}

	msgText := convertToMicrosoftTeamsMessage(diff, c.hostname())

	msg, err := adaptivecard.NewSimpleMessage(msgText, "Semaphore", true)
	if err != nil {
		return fmt.Errorf("error: (Microsoft Teams Notifier) create adaptive card message: %w", err)
	}

	sendCtx, cancel := context.WithTimeout(ctx, goteamsnotify.DefaultWebhookSendTimeout)
	defer cancel()

	err = c.client().SendWithContext(sendCtx, c.MicrosoftTeamsWebhookURL, msg)
	if err != nil {
		return fmt.Errorf("error: (Microsoft Teams Notifier) send webhook: %w", urlredact.RedactSecretPathError(err))
	}

	return nil
}

// client returns the Teams client, created on first use.
func (c *Notifier) client() *goteamsnotify.TeamsClient {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.teamsClient == nil {
		c.teamsClient = goteamsnotify.NewTeamsClient()
		if c.HTTPClient != nil {
			c.teamsClient.SetHTTPClient(c.HTTPClient)
		}
	}

	return c.teamsClient
}

func convertToMicrosoftTeamsMessage(diffCache notifier.DiffCache, hostname string) string {
	var msgText strings.Builder
	fmt.Fprintf(&msgText, "Changes detected in your feature flag file on: **%s**", hostname)

	// Deleted
	deletedKeys := make([]string, 0, len(diffCache.Deleted))
	for k := range diffCache.Deleted {
		deletedKeys = append(deletedKeys, k)
	}

	slices.Sort(deletedKeys)

	for _, key := range deletedKeys {
		fmt.Fprintf(&msgText, "\n * ❌ Flag **%s** deleted", key)
	}

	// Added
	addedKeys := make([]string, 0, len(diffCache.Added))
	for k := range diffCache.Added {
		addedKeys = append(addedKeys, k)
	}

	slices.Sort(addedKeys)

	for _, key := range addedKeys {
		fmt.Fprintf(&msgText, "\n * 🆕 Flag **%s** created%s", key, notifier.UpdatedBySuffix(diffCache.Added[key]))
	}

	// Updated
	updatedKeys := make([]string, 0, len(diffCache.Updated))
	for k := range diffCache.Updated {
		updatedKeys = append(updatedKeys, k)
	}

	slices.Sort(updatedKeys)

	for _, key := range updatedKeys {
		value := diffCache.Updated[key]
		fmt.Fprintf(&msgText, "\n * ✏️ Flag **%s** updated%s", key, notifier.UpdatedBySuffix(value.After))
		// Adaptive Card markdown has no inline code, so the changes are described without it.
		changes, err := notifier.DescribeChangesPlain(value.Before, value.After)
		if err != nil {
			fmt.Fprintf(&msgText, "\n   * %s: %s", notifier.ChangesUnavailable, err)

			continue
		}

		if len(changes) > 0 {
			_, _ = msgText.WriteString("\n" + notifier.ChangeList(changes, "   * ", 0))
		}
	}

	return msgText.String()
}

// hostname returns the machine name to send: the Hostname field, or the one of the operating system when it is empty.
func (c *Notifier) hostname() string {
	if c.Hostname != "" {
		return c.Hostname
	}

	name, _ := os.Hostname()

	return name
}
