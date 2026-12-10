package storekit_test

import (
	"errors"
	"fmt"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

const opGet = "Get"

var errTransportDown = errors.New("connection reset")

// The error that TransportFailure keeps holds no URL with a secret, also when the cause quotes one (a redirect target).
func TestTransportFailure_NoURLSecrets(t *testing.T) {
	t.Parallel()

	quoted := "https://u" + testsecret.Decode(
		"OnBA",
	) + "h.example/x?sig=" + testsecret.Decode(
		"U0VDUkVUTUFSS0VS",
	) + "#f"

	tests := []struct {
		err        error
		name       string
		wantText   string
		wantDenied bool
	}{
		{
			name: "a url.Error whose cause quotes a URL",
			err: &url.Error{
				Op: opGet, URL: quoted, Err: fmt.Errorf("redirect to %s: %w", quoted, errTransportDown),
			},
			wantText: "redirect to https://h.example/x: connection reset",
		},
		{
			name: "a wrapped url.Error whose cause quotes a URL",
			err: fmt.Errorf("do: %w", &url.Error{
				Op: opGet, URL: quoted, Err: fmt.Errorf("redirect to %s: %w", quoted, errTransportDown),
			}),
			wantText: "redirect to https://h.example/x: connection reset",
		},
		{
			name:     "a plain error that quotes a URL",
			err:      fmt.Errorf("calling %s: %w", quoted, errTransportDown),
			wantText: "calling https://h.example/x: connection reset",
		},
		{
			name: "a refused redirect",
			err: &url.Error{
				Op: opGet, URL: quoted, Err: fmt.Errorf("%w: %s", storekit.ErrHTTPRedirectRefused, quoted),
			},
			wantText:   "https://h.example/x",
			wantDenied: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := storekit.TransportFailure(tt.err)

			fetch, ok := errors.AsType[*objectstore.FetchError](got)
			require.True(t, ok)
			assert.Equal(t, tt.wantDenied, fetch.Reason == objectstore.ReasonDenied)
			assert.Equal(t, !tt.wantDenied, fetch.Retryable)

			shown := fmt.Sprintf("%v|%+v", got, got)
			assert.NotContains(t, shown, "SECRETMARKER")
			assert.NotContains(t, shown, "u:p")
			assert.Contains(t, shown, tt.wantText)
		})
	}
}
