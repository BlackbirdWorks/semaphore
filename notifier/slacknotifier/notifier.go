package slacknotifier

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

const (
	slackFooter  = "semaphore"
	colorDeleted = "#FF0000"
	colorUpdated = "#FFA500"
	colorAdded   = "#008000"
)

var errNoWebhookURL = errors.New("error: (Slack Notifier) invalid notifier configuration, no " +
	"SlackWebhookURL provided for the slack notifier")

var errErrorSlackNotifierWhile = errors.New("error: (Slack Notifier) while calling slack webhook, statusCode")

var _ notifier.Notifier = &Notifier{}

// Notifier is the component in charge of sending flag changes to Slack.
type Notifier struct {
	// HTTPClient sends the requests; nil is the default client. The relay gives one with client spans that record the
	// scheme and the host of the URL only (its path is the secret).
	HTTPClient      httpclient.HTTPClient
	SlackWebhookURL string
	// Hostname is the name of the machine that the message tells the changes were seen on; the relay gives it once
	// at its start. Empty is the name that the operating system gives to the machine.
	Hostname string
	init     sync.Once
}

type slackMessage struct {
	IconURL     string       `json:"icon_url,omitempty"` //nolint:tagliatelle // Slack incoming webhook API
	Text        string       `json:"text"`
	Attachments []attachment `json:"attachments"`
}

type attachment struct {
	Color      string   `json:"color"`
	Title      string   `json:"title"`
	Text       string   `json:"text,omitempty"`
	FooterIcon string   `json:"footer_icon,omitempty"` //nolint:tagliatelle // Slack incoming webhook API
	Footer     string   `json:"footer,omitempty"`
	MrkdwnIn   []string `json:"mrkdwn_in,omitempty"` //nolint:tagliatelle // Slack incoming webhook API
	Fields     []Field  `json:"fields"`
}

// Field is the representation of a field in a slack message.
type Field struct {
	Title string `json:"title"`
	Value string `json:"value"`
	Short bool   `json:"short"`
}

// escapeSlack escapes the characters Slack reserves for links and mentions, so flag values
// such as "<!channel>" are shown as typed. See https://api.slack.com/reference/surfaces/formatting#escaping
func escapeSlack(s string) string {
	// "&" goes first: the other two add one.
	s = strings.ReplaceAll(s, "&", "&amp;")
	s = strings.ReplaceAll(s, "<", "&lt;")

	return strings.ReplaceAll(s, ">", "&gt;")
}

// Notify is the notifying all the changes to the notifier.
func (c *Notifier) Notify(ctx context.Context, diff notifier.DiffCache) error {
	if c.SlackWebhookURL == "" {
		return errNoWebhookURL
	}

	// init the notifier
	c.init.Do(func() {
		if c.HTTPClient == nil {
			c.HTTPClient = httpclient.NoRedirectClient()
		}
	})

	slackURL, err := url.Parse(c.SlackWebhookURL)
	if err != nil {
		// the webhook URL is the secret of a Slack webhook, it must not be part of the error.
		return fmt.Errorf("error: (Slack Notifier) invalid SlackWebhookURL: %w", urlredact.RedactSecretPathError(err))
	}

	reqBody := convertToSlackMessage(diff, c.hostname())

	payload, err := json.Marshal(reqBody, jsonkit.Wire())
	if err != nil {
		return fmt.Errorf("error: (Slack Notifier) impossible to read differences; %w", err)
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, slackURL.String(), bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("error: (Slack Notifier) create request: %w", urlredact.RedactSecretPathError(err))
	}

	request.Header.Set("Content-Type", "application/json")

	response, err := c.HTTPClient.Do(request)
	if err != nil {
		return fmt.Errorf(
			"error: (Slack Notifier) error: while calling webhook: %w",
			urlredact.RedactSecretPathError(err),
		)
	}

	defer func() {
		httpclient.Drain(response.Body)
		//nolint:errcheck // best-effort HTTP body close after reading or on error path
		_ = response.Body.Close()
	}()

	if response.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("%w = %d", errErrorSlackNotifierWhile,
			response.StatusCode)
	}

	return nil
}

func convertToSlackMessage(diffCache notifier.DiffCache, hostname string) slackMessage {
	attachments := convertDeletedFlagsToSlackMessage(diffCache)
	attachments = append(attachments, convertUpdatedFlagsToSlackMessage(diffCache)...)
	attachments = append(attachments, convertAddedFlagsToSlackMessage(diffCache)...)
	res := slackMessage{
		Text:        fmt.Sprintf("Changes detected in your feature flag file on: *%s*", escapeSlack(hostname)),
		Attachments: attachments,
	}

	return res
}

func convertDeletedFlagsToSlackMessage(diffCache notifier.DiffCache) []attachment {
	attachments := make([]attachment, 0, len(diffCache.Deleted))
	for _, key := range slices.Sorted(maps.Keys(diffCache.Deleted)) {
		att := attachment{
			Title:  escapeSlack(fmt.Sprintf("❌ Flag %q deleted", key)),
			Color:  colorDeleted,
			Footer: slackFooter,
		}
		attachments = append(attachments, att)
	}

	return attachments
}

func convertUpdatedFlagsToSlackMessage(diffCache notifier.DiffCache) []attachment {
	attachments := make([]attachment, 0, len(diffCache.Updated))
	for _, key := range slices.Sorted(maps.Keys(diffCache.Updated)) {
		value := diffCache.Updated[key]
		att := attachment{
			Title:    escapeSlack(fmt.Sprintf("✏️ Flag %q updated%s", key, notifier.UpdatedBySuffix(value.After))),
			Color:    colorUpdated,
			Footer:   slackFooter,
			MrkdwnIn: []string{"text"},
		}

		changes, err := notifier.DescribeChanges(value.Before, value.After)
		if err != nil {
			att.Text = escapeSlack(fmt.Sprintf("%s: %s", notifier.ChangesUnavailable, err.Error()))
		} else {
			att.Text = escapeSlack(notifier.ChangeList(changes, "• ", 0))
		}

		attachments = append(attachments, att)
	}

	return attachments
}

func convertAddedFlagsToSlackMessage(diff notifier.DiffCache) []attachment {
	attachments := make([]attachment, 0, len(diff.Added))
	for _, key := range slices.Sorted(maps.Keys(diff.Added)) {
		value := diff.Added[key]
		att := attachment{
			Title:  escapeSlack(fmt.Sprintf("🆕 Flag %q created%s", key, notifier.UpdatedBySuffix(value))),
			Color:  colorAdded,
			Footer: slackFooter,
		}
		attachments = append(attachments, att)
	}

	return attachments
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
