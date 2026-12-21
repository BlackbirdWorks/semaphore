package discordnotifier

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"os"
	"slices"
	"sync"
	"unicode/utf8"

	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/stringsx"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

const (
	colorDeleted = 15158332
	colorUpdated = 16753920
	colorAdded   = 32768
	// Discord limits, see https://discord.com/developers/docs/resources/message#embed-object-embed-limits
	maxDiscordEmbeds      = 10
	maxDiscordTitle       = 256
	maxDiscordDescription = 4096
	maxDiscordTotal       = 6000
)

var (
	errErrorDiscordNotifierInvalid = errors.New(
		"error: (Discord Notifier) invalid notifier configuration, no DiscordWebhookURL provided",
	)
	errErrorDiscordNotifierWebhook = errors.New("error: (Discord Notifier) webhook call failed with statusCode")
)

var _ notifier.Notifier = &Notifier{}

// Notifier is the component in charge of sending flag changes to Discord.
type Notifier struct {
	// HTTPClient sends the requests; nil is the default client. The relay gives one with client spans that record the
	// scheme and the host of the URL only (its path is the secret).
	HTTPClient        httpclient.HTTPClient
	DiscordWebhookURL string
	// Hostname is the name of the machine that the message tells the changes were seen on; the relay gives it once
	// at its start. Empty is the name that the operating system gives to the machine.
	Hostname string
	init     sync.Once
}

type discordMessage struct {
	Content string  `json:"content"`
	Embeds  []embed `json:"embeds"`
}

type embed struct {
	Title       string `json:"title"`
	Description string `json:"description,omitempty"`
	// changes are the changes listed in Description, kept to shorten the list if the message is too long.
	changes []string
	Color   int `json:"color"`
}

// Notify is the notifying all the changes to the notifier.
func (c *Notifier) Notify(ctx context.Context, diff notifier.DiffCache) error {
	if c.DiscordWebhookURL == "" {
		return errErrorDiscordNotifierInvalid
	}

	// init the notifier
	c.init.Do(func() {
		if c.HTTPClient == nil {
			c.HTTPClient = httpclient.NoRedirectClient()
		}
	})

	discordURL, err := url.Parse(c.DiscordWebhookURL)
	if err != nil {
		// the webhook URL embeds the webhook token, it must not be part of the error.
		return fmt.Errorf(
			"error: (Discord Notifier) invalid DiscordWebhookURL: %w",
			urlredact.RedactSecretPathError(err),
		)
	}

	reqBody := convertToDiscordMessage(diff, c.hostname())

	payload, err := json.Marshal(reqBody, jsonkit.Wire())
	if err != nil {
		return fmt.Errorf("error: (Discord Notifier) failed to create message payload; %w", err)
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, discordURL.String(), bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("error: (Discord Notifier) create request: %w", urlredact.RedactSecretPathError(err))
	}

	request.Header.Set("Content-Type", "application/json")

	response, err := c.HTTPClient.Do(request)
	if err != nil {
		return fmt.Errorf("error: (Discord Notifier) error calling webhook: %w", urlredact.RedactSecretPathError(err))
	}
	defer func() {
		httpclient.Drain(response.Body)
		//nolint:errcheck // best-effort HTTP body close after reading or on error path
		_ = response.Body.Close()
	}()

	if response.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("%w = %d", errErrorDiscordNotifierWebhook,
			response.StatusCode,
		)
	}

	return nil
}

func convertToDiscordMessage(diffCache notifier.DiffCache, hostname string) discordMessage {
	embeds := convertDeletedFlagsToDiscordEmbed(diffCache)
	embeds = append(embeds, convertUpdatedFlagsToDiscordEmbed(diffCache)...)
	embeds = append(embeds, convertAddedFlagsToDiscordEmbed(diffCache)...)

	slices.SortFunc(embeds, func(a, b embed) int {
		return cmp.Compare(a.Title, b.Title)
	})

	if len(embeds) > maxDiscordEmbeds {
		embeds = embeds[:maxDiscordEmbeds-1]
		embeds = append(embeds, embed{
			Title: "Wow, lots of updates!\nToo many to fit here. 😔\n\nCheck the logs for the full list.",
			Color: colorDeleted,
		})
	}

	for i := range embeds {
		embeds[i].Title = stringsx.TruncateRunes(embeds[i].Title, maxDiscordTitle)
	}

	fitTotalLength(embeds)

	return discordMessage{
		Content: fmt.Sprintf("Changes detected in your feature flag file on: **%s**", hostname),
		Embeds:  embeds,
	}
}

func convertDeletedFlagsToDiscordEmbed(diffCache notifier.DiffCache) []embed {
	embeds := make([]embed, 0, len(diffCache.Deleted))
	for _, key := range slices.Sorted(maps.Keys(diffCache.Deleted)) {
		embeds = append(embeds, embed{
			Title: fmt.Sprintf("❌ Flag %q deleted", key),
			Color: colorDeleted,
		})
	}

	return embeds
}

func convertUpdatedFlagsToDiscordEmbed(diffCache notifier.DiffCache) []embed {
	embeds := make([]embed, 0, len(diffCache.Updated))
	for _, key := range slices.Sorted(maps.Keys(diffCache.Updated)) {
		value := diffCache.Updated[key]
		title := fmt.Sprintf("✏️ Flag %q updated%s", key, notifier.UpdatedBySuffix(value.After))
		item := embed{Title: title, Color: colorUpdated}

		changes, err := notifier.DescribeChanges(value.Before, value.After)
		if err != nil {
			item.Description = fmt.Sprintf("%s: %s", notifier.ChangesUnavailable, err.Error())
		} else {
			item.changes = changes
			item.Description = notifier.ChangeList(changes, "• ", maxDiscordDescription)
		}

		embeds = append(embeds, item)
	}

	return embeds
}

func convertAddedFlagsToDiscordEmbed(diff notifier.DiffCache) []embed {
	embeds := make([]embed, 0, len(diff.Added))
	for _, key := range slices.Sorted(maps.Keys(diff.Added)) {
		value := diff.Added[key]
		embeds = append(embeds, embed{
			Title: fmt.Sprintf("🆕 Flag %q created%s", key, notifier.UpdatedBySuffix(value)),
			Color: colorAdded,
		})
	}

	return embeds
}

// fitTotalLength shortens change lists so all embeds fit in the characters Discord accepts
// in one message. The budget is shared evenly: short lists stay whole and the longest are cut first.
func fitTotalLength(embeds []embed) {
	budget := maxDiscordTotal

	lists := make([]int, 0, len(embeds))
	for i, e := range embeds {
		budget -= utf8.RuneCountInString(e.Title)
		if len(e.changes) == 0 {
			budget -= utf8.RuneCountInString(e.Description)

			continue
		}

		lists = append(lists, i)
	}

	slices.SortStableFunc(lists, func(a, b int) int {
		return cmp.Compare(utf8.RuneCountInString(embeds[a].Description), utf8.RuneCountInString(embeds[b].Description))
	})

	for n, i := range lists {
		share := max(budget/(len(lists)-n), 1)
		if utf8.RuneCountInString(embeds[i].Description) > share {
			embeds[i].Description = notifier.ChangeList(embeds[i].changes, "• ", share)
		}

		budget -= utf8.RuneCountInString(embeds[i].Description)
	}
}

// hostname returns the machine name to send: the Hostname field, or the one of the operating system when it is empty.
func (c *Notifier) hostname() string {
	if c.Hostname != "" {
		return c.Hostname
	}

	//nolint:errcheck // hostname is optional metadata; empty string is valid fallback
	name, _ := os.Hostname()

	return name
}
