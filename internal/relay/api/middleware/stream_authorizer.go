package middleware

import (
	"net/http"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// StreamAuthorizer is a middleware that checks the API key of a streaming connection (websocket / SSE): the X-API-Key
// header or a bearer token, else the apiKey query parameter (see [helper.StreamAPIKey]).
// In flag set mode (flagsetManager is not nil) a key is accepted if it routes to a flag set, and the name of the
// flag set resolved here is the one the handler uses. exposeError adds the error to the body of a refusal.
func StreamAuthorizer(keys service.APIKeys, flagsetManager service.FlagSetResolver, exposeError bool) Func {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if keys.AuthenticationEnabled() {
				key, source, _ := parseCredentials(
					firstValue(r.Header[helper.XAPIKeyHeader]),
					r.Header[protocol.HeaderAuthorization],
					keys.MaxKeyLen(),
				)
				if source != helper.KeyFromXAPIKey && source != helper.KeyFromBearer {
					key = helper.QueryValue(r.URL.RawQuery, "apiKey")
				}

				req, ok := streamKeyAccepted(r, keys, flagsetManager, key)
				if !ok {
					helper.WriteRefusal(w, r, http.StatusUnauthorized, streamRefusal(exposeError))

					return
				}

				r = req
			}

			next.ServeHTTP(w, r)
		})
	}
}

func streamKeyAccepted(
	r *http.Request, keys service.APIKeys, flagsetManager service.FlagSetResolver, apiKey string,
) (*http.Request, bool) {
	if flagsetManager == nil || flagsetManager.IsDefaultFlagSet() {
		return r, keys.KeyExists(apiKey)
	}

	// An admin key is no key of a stream: it is refused like an unknown key, so that the main port does not tell a
	// right admin key from a wrong one.
	if ctx, ok := helper.AuthenticateFlagSetName(r.Context(), flagsetManager, apiKey); ok {
		return r.WithContext(ctx), true
	}

	return r, false
}

// streamRefusal is the body of the refusal of a stream: the error of the status is added at the debug level.
func streamRefusal(exposeError bool) string {
	if exposeError {
		return `{"message":"Unauthorized","error":"Unauthorized"}` + "\n"
	}

	return refusedKey
}
