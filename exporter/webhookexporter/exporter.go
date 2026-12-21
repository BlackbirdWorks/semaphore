package webhookexporter

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/signer"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

// maxReplyText is the most of the answer of the webhook that an error carries.
const maxReplyText = 512

var (
	errErrorWhileCallingThe = errors.New("error while calling the webhook, HTTP Code")
)

var _ exporter.Exporter = &Exporter{}

// Exporter is the exporter of your data to a webhook.
// It calls the EndpointURL with a POST request with the following format:
//
//	{
//	   "meta": {
//	     "hostname": "server01",
//	   },
//	   "events": [
//	     {
//	        "kind": "feature",
//	        "contextKind": "anonymousUser",
//	        "userKey": "14613538188334553206",
//	        "creationDate": 1618909178,
//	        "key": "test-flag",
//	        "variation": "Default",
//	        "value": false,
//	        "default": false
//	     },
//	   ]
//	 }
type Exporter struct {
	// HTTPClient sends the requests; nil is the default client. The relay gives one with client spans that record the
	// scheme and the host of the URL only (its path is the secret).
	HTTPClient httpclient.HTTPClient
	// Meta information that you want to send to your webhook (not mandatory)
	Meta map[string]string
	// Hostname is the value of the hostname entry of Meta when Meta has none; empty is the name of the machine, as the
	// operating system gives it. The relay gives the one it read once at its start.
	Hostname string
	// Headers (optional) the list of Headers to send to the endpoint
	Headers map[string][]string
	// EndpointURL of your webhook
	EndpointURL string
	// hostMeta is Meta with the hostname: the map of the caller is only read.
	hostMeta map[string]string
	// Secret used to sign your request body.
	Secret string
	init   sync.Once
}

// webhookPayload contains the body of the webhook.
type webhookPayload struct {
	// Meta are the extra information added during the configuration
	Meta map[string]string `json:"meta"`

	// events is the list of the event we send in the payload
	Events []exporter.ExportableEvent `json:"events"`
}

// Export is sending a collection of events in a webhook call.
func (f *Exporter) Export(
	ctx context.Context,
	events []exporter.ExportableEvent,
) error {
	f.init.Do(func() {
		if f.HTTPClient == nil {
			f.HTTPClient = httpclient.NoRedirectClient()
		}

		f.hostMeta = maps.Clone(f.Meta)
		if f.hostMeta == nil {
			f.hostMeta = make(map[string]string)
		}
		// if no hostname provided we return the hostname of the current machine
		if _, ok := f.hostMeta["hostname"]; !ok {
			hostname := f.Hostname
			if hostname == "" {
				//nolint:errcheck // hostname is optional metadata; empty string is valid fallback
				hostname, _ = os.Hostname()
			}

			f.hostMeta["hostname"] = hostname
		}
	})

	body := webhookPayload{
		Meta:   f.hostMeta,
		Events: events,
	}

	payload, err := json.Marshal(body, jsonkit.Wire())
	if err != nil {
		return fmt.Errorf("marshal webhook payload: %w", err)
	}

	// the headers of this request only: exports can overlap, and the configured map is never written.
	// A name that is not canonical ("content-type") is made canonical, so that the two never go out side by side.
	headers := http.Header{}

	for name, values := range f.Headers {
		for _, value := range values {
			headers.Add(name, value)
		}
	}

	headers.Set("Content-Type", "application/json")

	// if a secret is provided, we sign the body and add this signature as a header.
	if f.Secret != "" {
		headers.Set("X-Hub-Signature-256", signer.Sign(payload, []byte(f.Secret)))
	}

	// a *bytes.Reader gives the request its length and a body that can be sent again.
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, f.EndpointURL, bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("building the webhook request: %w", urlredact.RedactSecretPathError(err))
	}

	request.Header = headers
	response, err := f.HTTPClient.Do(request)
	// Log if something went wrong while calling the webhook.
	if err != nil {
		// the endpoint URL may carry a secret and net/http errors embed it.
		return fmt.Errorf("calling the webhook: %w", urlredact.RedactSecretPathError(err))
	}

	defer func() {
		httpclient.Drain(response.Body)
		//nolint:errcheck // best-effort HTTP body close after reading or on error path
		_ = response.Body.Close()
	}()

	if response.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("%w %d received, response: %s", errErrorWhileCallingThe,
			response.StatusCode,
			replyText(response.Body),
		)
	}

	return nil
}

// IsBulk return false if we should directly send the data as soon as it is produce
// and true if we collect the data to send them in bulk.
func (*Exporter) IsBulk() bool {
	return true
}

// replyText is the first bytes of the answer of the remote as one line: a control character and a run of spaces
// become one space.
func replyText(body io.Reader) string {
	var text bytes.Buffer

	//nolint:errcheck // best-effort error-body snippet read for diagnostics
	_, _ = io.CopyN(&text, body, maxReplyText)

	return strings.Join(strings.Fields(strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}

		return r
	}, string(wholeRunes(text.Bytes())))), " ")
}

// wholeRunes cuts a character that the limit split off the end of data, so that the text has no replacement character
// that the remote did not send.
func wholeRunes(data []byte) []byte {
	for i := 1; i <= min(utf8.UTFMax, len(data)); i++ {
		if !utf8.RuneStart(data[len(data)-i]) {
			continue
		}

		if !utf8.FullRune(data[len(data)-i:]) {
			return data[:len(data)-i]
		}

		break
	}

	return data
}
