package storekit

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"
	"unicode"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// Causes carried by the [*objectstore.FetchError] of a [GCSStore] or an [AzureBlobStore], and by the errors of their
// constructors. They are for [errors.Is]; the reader reports only the reason. None of them holds a name, a URL or a
// secret.
var (
	// ErrCloudKeyRefused is the cause of a key that is not a clean relative slash path of at most [MaxCloudKeyBytes].
	ErrCloudKeyRefused = errors.New("objectstore: object key refused")
	// ErrCloudAuth is the cause of a 401 or 403 answer.
	ErrCloudAuth = errors.New("objectstore: object store access refused")
	// ErrCloudStatus is the cause of an answer with a status the store does not map to a result of its own.
	ErrCloudStatus = errors.New("objectstore: unexpected object store status")
	// ErrCloudNoContainer is the cause of an answer that says the bucket or the container does not exist: the
	// configuration is wrong, not the object.
	ErrCloudNoContainer = errors.New("objectstore: the bucket or container does not exist")
	// ErrCloudNoValidator is the cause of an answer without the generation or ETag of the object: the reader could
	// not tell a later change.
	ErrCloudNoValidator = errors.New("objectstore: the answer holds no generation or ETag")
)

const (
	// MaxCloudKeyBytes is the longest key (prefix included) the stores of Google Cloud Storage and Azure Blob
	// Storage read: both services allow 1024.
	MaxCloudKeyBytes = 1024
	// DefaultCloudRequestTimeout bounds one Get of a cloud store, from the request to the last byte.
	DefaultCloudRequestTimeout = 30 * time.Second
	// MaxCloudRequestTimeout is the largest request timeout of a cloud store.
	MaxCloudRequestTimeout = MaxHTTPTimeout
	// MaxCloudRetryAfter bounds the Retry-After the stores pass on to the reader.
	MaxCloudRetryAfter = MaxHTTPRetryAfter

	secretRedacted = "[redacted]"
)

// Secret is a credential of a store. Every way to print it, encode it or log it gives a marker; the content comes
// out of [Secret.Reveal] only.
type Secret struct{ value string }

// NewSecret wraps a credential.
func NewSecret(value string) Secret { return Secret{value: value} }

// Reveal returns the content.
func (s Secret) Reveal() string { return s.value }

// IsSet reports whether the secret is not empty.
func (s Secret) IsSet() bool { return s.value != "" }

// Format implements [fmt.Formatter]: no verb prints the content.
func (Secret) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte(secretRedacted)) }

// String implements [fmt.Stringer].
func (Secret) String() string { return secretRedacted }

// MarshalJSON implements [json.Marshaler].
func (Secret) MarshalJSON() ([]byte, error) {
	out, err := jsonv2.Marshal(secretRedacted, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("secret: %w", err)
	}

	return out, nil
}

// MarshalYAML implements the Marshaler of gopkg.in/yaml.v3.
func (Secret) MarshalYAML() (any, error) { return secretRedacted, nil }

// LogValue implements [slog.LogValuer].
func (Secret) LogValue() slog.Value { return slog.StringValue(secretRedacted) }

// maxCloudSegments is the number of path segments a blob name may have (Azure: 254).
const maxCloudSegments = 254

// ValidCloudKey reports whether key is a clean relative slash path (see [ValidKey]) of at most
// [MaxCloudKeyBytes], with no control character (Google refuses a carriage return and a line feed in a name), no
// trailing dot (Azure drops it from the address of a blob) and at most 254 segments (Azure).
func ValidCloudKey(key string) bool {
	return len(key) <= MaxCloudKeyBytes && ValidKey(key) && !strings.HasSuffix(key, ".") &&
		strings.Count(key, "/") < maxCloudSegments &&
		!strings.ContainsFunc(key, unicode.IsControl)
}

// ValidCloudName reports whether key is a valid key whose object name below prefix still fits the limit of the
// services: the limits (bytes and, for Azure, 254 path segments) hold for the whole name.
func ValidCloudName(prefix, key string) bool {
	return ValidCloudKey(key) && ValidCloudKey(CloudName(prefix, key))
}

// ValidCloudPrefix reports whether prefix is empty or a clean relative slash path; one trailing slash is allowed.
func ValidCloudPrefix(prefix string) bool {
	trimmed := strings.TrimSuffix(prefix, "/")

	return prefix == "" || trimmed != "" && ValidCloudKey(trimmed)
}

// ValidCloudEndpoint reports why an endpoint override is not accepted, or nil: https, or http for a loopback host
// (an emulator); no credentials, query or fragment. The service credentials may travel to it.
func ValidCloudEndpoint(raw string) error { return ValidHTTPBaseURL(raw, false) }

// CloudName is the object name of key below prefix.
func CloudName(prefix, key string) string {
	if prefix == "" {
		return key
	}

	return strings.TrimSuffix(prefix, "/") + "/" + key
}

// CheckCloudSetting is the validation the two constructors share.
func CheckCloudSetting(name, prefix, endpoint string, timeout time.Duration) error {
	switch {
	case strings.TrimSpace(name) == "":
		return fmt.Errorf("%w: the bucket or container is required", objectstore.ErrInvalidConfig)
	case !ValidCloudPrefix(prefix):
		return fmt.Errorf("%w: the prefix is not a clean relative path", objectstore.ErrInvalidConfig)
	case timeout < 0 || timeout > MaxCloudRequestTimeout:
		return fmt.Errorf("%w: the request timeout is out of bounds", objectstore.ErrInvalidConfig)
	}

	if endpoint != "" {
		err := ValidCloudEndpoint(endpoint)
		if err != nil {
			return err
		}
	}

	return nil
}

// StatusResult maps the status of a failed answer to the results of [objectstore.ObjectStore]. throttled marks a 5xx
// that the service uses to ask for a slower rate.
func StatusResult(status int, wait time.Duration, throttled bool) error {
	switch {
	case status == http.StatusNotFound, status == http.StatusGone:
		return objectstore.ErrNotFound
	case status == http.StatusUnauthorized, status == http.StatusForbidden:
		return &objectstore.FetchError{Err: ErrCloudAuth, Reason: objectstore.ReasonDenied}
	case status == http.StatusTooManyRequests:
		return &objectstore.FetchError{
			Err: CloudStatus(
				status,
			), Reason: objectstore.ReasonError, Retryable: true, Throttled: true, RetryAfter: wait,
		}
	case status >= http.StatusInternalServerError, status == http.StatusRequestTimeout:
		return &objectstore.FetchError{
			Err: CloudStatus(
				status,
			), Reason: objectstore.ReasonError, Retryable: true, Throttled: throttled, RetryAfter: wait,
		}
	case status >= http.StatusBadRequest:
		return &objectstore.FetchError{Err: CloudStatus(status), Reason: objectstore.ReasonDenied}
	}

	return &objectstore.FetchError{Err: CloudStatus(status), Reason: objectstore.ReasonError}
}

// EndedFailure maps an error that arrived with a context that has ended: the error of the context is the cause, so
// that the reader tells a cancellation and a deadline from a failure of the backend.
func EndedFailure(ctx context.Context) error {
	return &objectstore.FetchError{Err: ctx.Err(), Reason: objectstore.ReasonError, Retryable: true}
}

// CloudStatus is the cause of an answer with a status that the store does not map to a result of its own.
func CloudStatus(status int) error { return fmt.Errorf("%w: %d", ErrCloudStatus, status) }
