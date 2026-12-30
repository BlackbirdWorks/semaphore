//go:build docker

package ofrepconformance_test

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// callTimeout bounds one request to a driver; an events request waits up to half of it.
const callTimeout = time.Minute

// The requests and answers of the driver contract, /v1 (docs/driver.md of BlackbirdWorks/ofrep-providers).
type (
	driverHealth struct {
		Driver    string           `json:"driver"`
		Providers []driverProvider `json:"providers"`
	}

	driverProvider struct {
		Kind        string        `json:"kind"`
		SDK         string        `json:"sdk"`
		Version     string        `json:"version"`
		OpenFeature openFeatureID `json:"openfeature"`
	}

	openFeatureID struct {
		SDK     string `json:"sdk"`
		Version string `json:"version"`
	}

	trackRequest struct {
		Context map[string]any `json:"context,omitzero"`
		Details trackDetails   `json:"details"`
		Name    string         `json:"name"`
	}

	trackDetails struct {
		Attributes map[string]any `json:"attributes"`
		Value      float64        `json:"value"`
	}

	clientOptions struct {
		Cache                 string `json:"cache,omitzero"`
		Mode                  string `json:"mode,omitzero"`
		PollIntervalMs        int    `json:"pollIntervalMs,omitzero"`
		TimeoutMs             int    `json:"timeoutMs,omitzero"`
		DataFlushIntervalMs   int    `json:"dataFlushIntervalMs,omitzero"`
		Stream                bool   `json:"stream,omitzero"`
		DisableDataCollection bool   `json:"disableDataCollection,omitzero"`
	}

	clientConfig struct {
		Kind     string         `json:"kind"`
		RelayURL string         `json:"relayUrl"`
		APIKey   string         `json:"apiKey,omitzero"`
		Context  map[string]any `json:"context,omitzero"`
		Options  clientOptions  `json:"options"`
	}

	evaluationRequest struct {
		Context map[string]any `json:"context,omitzero"`
		FlagKey string         `json:"flagKey"`
		Type    string         `json:"type"`
		Default jsontext.Value `json:"default"`
	}

	// details is what the SDK of a client answers for one evaluation.
	details struct {
		FlagMetadata map[string]any `json:"flagMetadata,omitzero"`
		Value        any            `json:"value"`
		Variant      string         `json:"variant,omitzero"`
		Reason       string         `json:"reason,omitzero"`
		ErrorCode    string         `json:"errorCode,omitzero"`
		ErrorMessage string         `json:"errorMessage,omitzero"`
	}

	driverError struct {
		Code    string `json:"code"`
		Message string `json:"message"`
		Class   string `json:"class"`
	}

	driverFailure struct {
		Error driverError `json:"error"`
	}

	providerEvent struct {
		Type         string   `json:"type"`
		Message      string   `json:"message,omitzero"`
		ErrorCode    string   `json:"errorCode,omitzero"`
		FlagsChanged []string `json:"flagsChanged,omitzero"`
		N            int      `json:"n"`
	}

	providerEvents struct {
		Events []providerEvent `json:"events"`
		Last   int             `json:"last"`
	}

	contextChange struct {
		Context map[string]any `json:"context"`
	}
)

// sdkClient is one SDK and provider instance in a driver.
type sdkClient struct {
	base string
	id   string
}

// call sends one request of the contract and returns the status and the body.
func call(ctx context.Context, t require.TestingT, method, target string, body any) (int, []byte) {
	var payload io.Reader = http.NoBody

	if body != nil {
		raw, err := json.Marshal(body, jsonkit.Wire())
		require.NoError(t, err)

		payload = bytes.NewReader(raw)
	}

	req, err := http.NewRequestWithContext(ctx, method, target, payload)
	require.NoError(t, err)

	client := &http.Client{Timeout: callTimeout}

	resp, err := client.Do(req)
	require.NoError(t, err)

	defer func() { assert.NoError(t, resp.Body.Close()) }()

	answer, err := io.ReadAll(resp.Body)
	require.NoError(t, err)

	return resp.StatusCode, answer
}

// decodeAnswer reads an answer of a driver into out.
func decodeAnswer(t require.TestingT, raw []byte, out any) {
	require.NoError(t, json.Unmarshal(raw, out, jsonkit.Lenient()), "%s", raw)
}

func newSDKClient(driverURL, id string) sdkClient {
	return sdkClient{base: driverURL + "/v1/clients/" + url.PathEscape(id), id: id}
}

// create creates the instance; it returns the error of the SDK when the provider cannot get ready.
func (c sdkClient) create(ctx context.Context, t *testing.T, config *clientConfig) *driverError {
	t.Helper()

	status, raw := call(ctx, t, http.MethodPut, c.base, config)
	if status == http.StatusUnprocessableEntity {
		var failure driverFailure

		decodeAnswer(t, raw, &failure)

		return &failure.Error
	}

	require.Equal(t, http.StatusOK, status, "create %s: %s", config.Kind, raw)
	t.Cleanup(func() {
		// the context of the test is done at the time of the cleanup
		code, answer := call(context.WithoutCancel(ctx), t, http.MethodDelete, c.base, nil)
		assert.Equal(t, http.StatusNoContent, code, "%s", answer)
	})

	return nil
}

func (c sdkClient) evaluate(ctx context.Context, t require.TestingT, request *evaluationRequest) details {
	status, raw := call(ctx, t, http.MethodPost, c.base+"/evaluate", request)
	require.Equal(t, http.StatusOK, status, "evaluate %s: %s", request.FlagKey, raw)

	var out details

	decodeAnswer(t, raw, &out)

	return out
}

func (c sdkClient) setContext(ctx context.Context, t require.TestingT, evalCtx map[string]any) {
	status, raw := call(ctx, t, http.MethodPut, c.base+"/context", &contextChange{Context: evalCtx})
	require.Equal(t, http.StatusOK, status, "context: %s", raw)
}

func (c sdkClient) track(ctx context.Context, t require.TestingT, request *trackRequest) {
	status, raw := call(ctx, t, http.MethodPost, c.base+"/track", request)
	require.Equal(t, http.StatusOK, status, "track %s: %s", request.Name, raw)
}

// events waits up to a minute for an event after the given one.
func (c sdkClient) events(ctx context.Context, t require.TestingT, after int) providerEvents {
	target := c.base + "/events?waitMs=30000&after=" + strconv.Itoa(after)
	status, raw := call(ctx, t, http.MethodGet, target, nil)
	require.Equal(t, http.StatusOK, status, "events: %s", raw)

	var out providerEvents

	decodeAnswer(t, raw, &out)

	return out
}
