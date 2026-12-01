package storekit_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
)

func TestStatusResult(t *testing.T) {
	t.Parallel()

	const wait = 7 * time.Second

	tests := []struct {
		sentinel  error
		name      string
		reason    string
		status    int
		retryWait time.Duration
		throttled bool
		retryable bool
		throttle  bool
	}{
		{name: "404 is not found", status: http.StatusNotFound, sentinel: objectstore.ErrNotFound},
		{name: "410 is not found", status: http.StatusGone, sentinel: objectstore.ErrNotFound},
		{name: "401 is denied", status: http.StatusUnauthorized, reason: objectstore.ReasonDenied},
		{name: "403 is denied", status: http.StatusForbidden, reason: objectstore.ReasonDenied},
		{
			name: "429 is a throttle", status: http.StatusTooManyRequests, reason: objectstore.ReasonError,
			retryable: true, throttle: true, retryWait: wait,
		},
		{
			name: "503 that the service uses to slow down", status: http.StatusServiceUnavailable, throttled: true,
			reason: objectstore.ReasonError, retryable: true, throttle: true, retryWait: wait,
		},
		{
			name: "500 is retryable and not a throttle", status: http.StatusInternalServerError,
			reason: objectstore.ReasonError, retryable: true, retryWait: wait,
		},
		{
			name: "408 is retryable", status: http.StatusRequestTimeout, reason: objectstore.ReasonError,
			retryable: true, retryWait: wait,
		},
		{name: "400 is denied", status: http.StatusBadRequest, reason: objectstore.ReasonDenied},
		{name: "304 is a failure", status: http.StatusNotModified, reason: objectstore.ReasonError},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := storekit.StatusResult(tt.status, wait, tt.throttled)

			if tt.sentinel != nil {
				require.ErrorIs(t, err, tt.sentinel)

				return
			}

			fetchErr, ok := errors.AsType[*objectstore.FetchError](err)
			require.True(t, ok, "%v", err)

			assert.Equal(t, tt.reason, fetchErr.Reason)
			assert.Equal(t, tt.retryable, fetchErr.Retryable)
			assert.Equal(t, tt.throttle, fetchErr.Throttled)
			assert.Equal(t, tt.retryWait, fetchErr.RetryAfter)
		})
	}
}

func TestCheckCloudSetting(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		bucket   string
		prefix   string
		endpoint string
		wantErr  string
		timeout  time.Duration
	}{
		{name: "a bucket is enough", bucket: "b"},
		{name: "a clean prefix", bucket: "b", prefix: "tenant/a/"},
		{name: "a loopback endpoint over http", bucket: "b", endpoint: "http://127.0.0.1:9000"},
		{name: "a timeout at the bound", bucket: "b", timeout: storekit.MaxCloudRequestTimeout},
		{name: "no bucket", bucket: " ", wantErr: "the bucket or container is required"},
		{name: "an unclean prefix", bucket: "b", prefix: "a/../b", wantErr: "the prefix is not a clean relative path"},
		{
			name:    "a negative timeout",
			bucket:  "b",
			timeout: -time.Second,
			wantErr: "the request timeout is out of bounds",
		},
		{
			name: "a timeout over the bound", bucket: "b", timeout: storekit.MaxCloudRequestTimeout + time.Second,
			wantErr: "the request timeout is out of bounds",
		},
		{name: "an endpoint over plain http", bucket: "b", endpoint: "http://example.com", wantErr: "http"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := storekit.CheckCloudSetting(tt.bucket, tt.prefix, tt.endpoint, tt.timeout)

			if tt.wantErr == "" {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// TestSecret: no way to print or encode a secret shows its content.
func TestSecret(t *testing.T) {
	t.Parallel()

	const content = "S3CR3T-VALUE-0123456789"

	secret := storekit.NewSecret(content)

	assert.True(t, secret.IsSet())
	assert.False(t, storekit.NewSecret("").IsSet())
	assert.Equal(t, content, secret.Reveal())

	asJSON, err := json.Marshal(secret)
	require.NoError(t, err)

	asYAML, err := yaml.Marshal(secret)
	require.NoError(t, err)

	var logged strings.Builder

	slog.New(slog.NewTextHandler(&logged, nil)).LogAttrs(t.Context(), slog.LevelInfo, "x", slog.Any("secret", secret))

	for name, got := range map[string]string{
		"%v": fmt.Sprintf("<%v>", secret), "%+v": fmt.Sprintf("%+v", secret), "%#v": fmt.Sprintf("%#v", secret),
		"json": string(asJSON), "yaml": string(asYAML),
		"slog": logged.String(),
	} {
		assert.NotEmpty(t, got, name)
		assert.NotContains(t, got, content, name)
	}
}

func TestInterrupted(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	for _, err := range []error{storekit.Interrupted(ctx.Err()), storekit.EndedFailure(ctx)} {
		fetchErr, ok := errors.AsType[*objectstore.FetchError](err)
		require.True(t, ok, "%v", err)

		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, objectstore.ReasonError, fetchErr.Reason)
		assert.True(t, fetchErr.Retryable)
	}
}

func TestReadBody(t *testing.T) {
	t.Parallel()

	short := int64(10)

	tests := []struct {
		sentinel error
		length   *int64
		body     string
		name     string
		limit    int64
		retry    bool
	}{
		{name: "the whole body", body: "abc", limit: 10},
		{name: "a body over the limit", body: strings.Repeat("x", 11), limit: 10, sentinel: objectstore.ErrTooLarge},
		{name: "a body that ends before its length", body: "abc", length: &short, limit: 100, retry: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			data, err := storekit.ReadBody(strings.NewReader(tt.body), tt.length, tt.limit)

			switch {
			case tt.sentinel != nil:
				require.ErrorIs(t, err, tt.sentinel)
			case tt.retry:
				fetchErr, ok := errors.AsType[*objectstore.FetchError](err)
				require.True(t, ok, "%v", err)
				assert.True(t, fetchErr.Retryable)
			default:
				require.NoError(t, err)
				assert.Equal(t, tt.body, string(data))
			}
		})
	}
}

func TestWholeSecond(t *testing.T) {
	t.Parallel()

	when := time.Date(2025, time.March, 15, 10, 30, 0, 987000000, time.UTC)

	assert.Equal(t, time.Date(2025, time.March, 15, 10, 30, 0, 0, time.UTC), storekit.WholeSecond(when))
}
