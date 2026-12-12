package semaphore

import (
	"fmt"
	"log/slog"
	"net/http"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/requestlog"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
)

// SSEFlagChange is the controller for the SSE flag change endpoint.
type SSEFlagChange struct {
	sseService     stream.SSEService
	flagsetManager service.FlagSetResolver
	// logEnabled tells whether a level is logged without building the request logger; nil means it is.
	logEnabled LevelCheck
}

// NewSSEFlagChange is the constructor to create a new controller to handle SSE
// requests to be notified about flag changes.
func NewSSEFlagChange(
	sseService stream.SSEService,
	flagsetManager service.FlagSetResolver,
) *SSEFlagChange {
	return &SSEFlagChange{
		sseService:     sseService,
		flagsetManager: flagsetManager,
	}
}

// WithLogEnabled sets the check that tells whether a log level is on, so that the handler builds the request logger
// only for a record that is written. It returns the handler.
func (h *SSEFlagChange) WithLogEnabled(check LevelCheck) *SSEFlagChange {
	h.logEnabled = check

	return h
}

// Handler is the entry point for the SSE endpoint to be notified of flag changes.
func (h *SSEFlagChange) Handler(w http.ResponseWriter, r *http.Request) error {
	apiKey := helper.StreamAPIKey(r)

	flagsetName, err := helper.RequestFlagSetName(r.Context(), h.flagsetManager, apiKey)
	if err != nil {
		return fmt.Errorf(
			"binding the request of the flag change stream: %w",
			helper.NewHTTPError(http.StatusBadRequest, err.Error()),
		)
	}

	if h.logEnabled.On(r.Context(), slog.LevelDebug) {
		requestlog.From(r.Context()).LogAttrs(
			r.Context(),
			slog.LevelDebug,
			"SSE client connecting",
		)
	}

	// The stream service routes by the "stream" query parameter.
	// We need to set the "stream" query parameter to the flagset name.
	// We also need to delete the "apiKey" query parameter: the service routes the request to the
	// correct flagset by "stream", after that point the apiKey is not needed anymore, so we delete it.
	query := r.URL.Query()
	if apiKey == "" {
		// no key: the stream of the clients without a key, closed when the public flags are withdrawn
		query.Set("stream", stream.AnonymousStreamPrefix+flagsetName)
	} else {
		query.Set("stream", flagsetName)
	}

	query.Del("apiKey")
	r.URL.RawQuery = query.Encode()

	// the stream resumes from the Last-Event-ID of the client: the configuration the flag set serves is read when the
	// client is subscribed
	r = r.WithContext(stream.ContextWithState(r.Context(), h.state(apiKey)))

	if apiKey == "" {
		h.sseService.ServeHTTP(w, r)

		return nil
	}

	h.sseService.ServeKeyed(w, r, apiKey, func() bool {
		current, nameErr := h.flagsetManager.FlagSetName(apiKey)

		return nameErr == nil && current == flagsetName
	})

	return nil
}

// state reads the configuration that the flag set of the key (the public one without a key) serves now. A flag set
// that serves no versions has nothing to compare; a lookup that fails is an error the stream service counts.
func (h *SSEFlagChange) state(apiKey string) stream.State {
	return func() (stream.ConfigIdentity, error) {
		set, err := h.flagsetManager.FlagSet(apiKey)
		if err != nil {
			return stream.ConfigIdentity{}, fmt.Errorf("reading the flag set of the stream: %w", err)
		}

		if set == nil || set.Capabilities().Versioned == nil {
			return stream.ConfigIdentity{}, stream.ErrNoConfig
		}

		versioned := set.Capabilities().Versioned

		return stream.ConfigIdentity{
			ETag: versioned.ConfigETag(), ModifiedAt: versioned.ConfigModified(), Snapshot: versioned.ConfigSnapshot(),
			Stamp: versioned.ConfigStamp(),
		}, nil
	}
}
