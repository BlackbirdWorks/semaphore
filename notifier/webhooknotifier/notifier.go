package webhooknotifier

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
	"sync"

	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/httpclient"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/signer"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

const (
	hostnameKey      = "hostname"
	xHubSignature256 = "X-Hub-Signature-256"
)

var (
	errInvalidNotifierConfigurationNo = errors.New(
		"invalid notifier configuration, no endpointURL provided for the webhook notifier",
	)
	errErrorWhileCallingWebhook = errors.New("error: while calling webhook, statusCode")
)

var _ notifier.Notifier = &Notifier{}

// webhookReqBody is the format we are sending to the webhook.
type webhookReqBody struct {
	Meta  map[string]string  `json:"meta"`
	Flags notifier.DiffCache `json:"flags"`
}

// Notifier will call your endpoint URL with a POST request with the following format
//
//	{
//	  "meta": {
//	    "hostname": "server01"
//	  },
//	  "flags": {
//	    "deleted": {
//	      "test-flag": {
//	        "rule": "key eq \"random-key\"",
//	        "percentage": 100,
//	        "true": true,
//	        "false": false,
//	        "default": false
//	      }
//	    },
//	    "added": {
//	      "test-flag3": {
//	        "percentage": 5,
//	        "true": "test",
//	        "false": "false",
//	        "default": "default"
//	      }
//	    },
//	    "updated": {
//	      "test-flag2": {
//	        "old_value": {
//	          "rule": "key eq \"not-a-key\"",
//	          "percentage": 100,
//	          "true": true,
//	          "false": false,
//	          "default": false
//	        },
//	        "new_value": {
//	          "disable": true,
//	          "rule": "key eq \"not-a-key\"",
//	          "percentage": 100,
//	          "true": true,
//	          "false": false,
//	          "default": false
//	        }
//	      }
//	    }
//	  }
//	}
type Notifier struct {
	// HTTPClient sends the requests; nil is the default client. The relay gives one with client spans that record the
	// scheme and the host of the URL only (its path is the secret).
	HTTPClient httpclient.HTTPClient
	// Meta (optional) information that you want to send to your webhook
	Meta map[string]string
	// Headers (optional) the list of Headers to send to the endpoint
	Headers map[string][]string
	// EndpointURL of your webhook
	EndpointURL string
	// Optional: Secret used to sign your request body.
	Secret string
	// hostMeta is Meta with the hostname: the map of the caller is only read.
	hostMeta map[string]string
	// Hostname is the value of the "hostname" key of Meta when Meta has none; the relay gives it once at its start.
	// Empty is the name that the operating system gives to the machine.
	Hostname string
	init     sync.Once
}

// Notify is the notifying all the changes to the notifier.
func (c *Notifier) Notify(ctx context.Context, diff notifier.DiffCache) error {
	if c.EndpointURL == "" {
		return errInvalidNotifierConfigurationNo
	}

	c.init.Do(c.setup)

	endpointURL, err := url.Parse(c.EndpointURL)
	if err != nil {
		// the endpoint URL may embed credentials, it must not be part of the error.
		return fmt.Errorf("error: (Webhook Notifier) invalid EnpointURL: %w", urlredact.RedactSecretPathError(err))
	}

	// Create request body
	reqBody := webhookReqBody{
		Meta:  c.hostMeta,
		Flags: diff,
	}

	payload, err := json.Marshal(reqBody, jsonkit.Wire())
	if err != nil {
		return fmt.Errorf("error: (Webhook Notifier) impossible to read differences; %w", err)
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpointURL.String(), bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("error: (Webhook Notifier) create request: %w", urlredact.RedactSecretPathError(err))
	}

	request.Header = c.requestHeaders(payload)

	response, err := c.HTTPClient.Do(request)
	// Log if something went wrong while calling the webhook.
	if err != nil {
		return fmt.Errorf("error: while calling webhook: %w", urlredact.RedactSecretPathError(err))
	}

	defer func() {
		httpclient.Drain(response.Body)
		//nolint:errcheck // best-effort HTTP body close after reading or on error path
		_ = response.Body.Close()
	}()

	if response.StatusCode >= http.StatusMultipleChoices {
		return fmt.Errorf("%w = %d", errErrorWhileCallingWebhook, response.StatusCode)
	}

	return nil
}

// setup prepares the notifier for its first notification: the HTTP client and the meta data of the request.
func (c *Notifier) setup() {
	if c.HTTPClient == nil {
		c.HTTPClient = httpclient.NoRedirectClient()
	}

	// the map of the caller is only read: the request carries a copy
	c.hostMeta = maps.Clone(c.Meta)
	if c.hostMeta == nil {
		c.hostMeta = make(map[string]string)
	}

	// if no hostname provided we return the hostname of the current machine
	if _, ok := c.hostMeta[hostnameKey]; !ok {
		hostname := c.Hostname
		if hostname == "" {
			//nolint:errcheck // hostname is optional metadata; empty string is valid fallback
			hostname, _ = os.Hostname()
		}

		c.hostMeta[hostnameKey] = hostname
	}
}

// requestHeaders returns the headers of one request. Notifications can overlap, so each request needs its own
// headers and signature.
func (c *Notifier) requestHeaders(payload []byte) http.Header {
	// a name that is not canonical ("content-type") is made canonical, so that the two never go out side by side
	headers := make(http.Header, len(c.Headers))

	for name, values := range c.Headers {
		for _, value := range values {
			headers.Add(name, value)
		}
	}

	headers.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

	// if a secret is provided we sign the body and add this signature as a header.
	if c.Secret != "" {
		headers.Set(xHubSignature256, signer.Sign(payload, []byte(c.Secret)))
	}

	return headers
}
