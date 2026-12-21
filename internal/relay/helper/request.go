package helper

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/blackbirdworks/huma-middleware/middleware/logging"

	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

const (
	// KeyNone is a request that carries no key.
	KeyNone KeySource = iota
	// KeyFromXAPIKey is a key of the X-API-Key header.
	KeyFromXAPIKey
	// KeyFromBearer is a token of an Authorization header with the Bearer scheme.
	KeyFromBearer
	// KeyFromBare is the value of an Authorization header that has no scheme at all (a key sent as it is). The
	// authentication refuses it; the lookups of a flag set accept it, as GO Feature Flag does.
	KeyFromBare
)

// bearerScheme is the scheme word alone.
const bearerScheme = "Bearer"

// The messages of the refusal of a key, the ones the key authentication sends for a key that is not accepted: one for
// a key of the X-API-Key header, one for a bearer token.
const (
	RefusedKeyMessage    = "Unauthorized"
	RefusedBearerMessage = "authenticating the API key: code=401, message=invalid key"
)

// flagSetLogKey is the attribute of the logs of a request that carries the name of its flag set, once it is known.
const flagSetLogKey = "flagset"

// resolvedFlagSetNameKey is the key of the name of the flag set that the stream authentication resolved.
const resolvedFlagSetNameKey contextKey = iota

const (
	// minKeyByte is the first printable ASCII byte (space); bytes below it are control characters.
	minKeyByte = 0x20
	// delKeyByte is ASCII DEL, the other control character a key may not hold.
	delKeyByte = 0x7F
	// asciiLowerBit folds an ASCII upper-case letter to lower case.
	asciiLowerBit = 0x20
)

// KeySource tells where [ParseAPIKey] found the key of a request.
type KeySource uint8

// contextKey is the type of the keys of the values the authentication of a stream keeps in the context of a request.
type contextKey int

// HasBearerPrefix reports whether value starts with the Bearer scheme and its single space (case-insensitive for ASCII
// letters, RFC 9110) followed by at least one byte.
func HasBearerPrefix(value string) bool {
	prefix := protocol.BearerPrefix
	if len(value) <= len(prefix) {
		return false
	}

	for i := range len(prefix) {
		got, want := value[i], prefix[i]
		if got == want {
			continue
		}

		if want == ' ' || (got|asciiLowerBit) != (want|asciiLowerBit) {
			return false
		}
	}

	return true
}

// BearerToken returns the token of an Authorization value with the Bearer scheme (the scheme is case-insensitive,
// RFC 9110) and whether the value is one. The token is what follows the scheme and its one space, as it is: blanks in
// front of it make another key, which the authentication refused before and still does. An empty token is not one.
func BearerToken(value string) (string, bool) {
	if !HasBearerPrefix(value) {
		return "", false
	}

	token := value[len(protocol.BearerPrefix):]

	return token, IsKey(token)
}

// IsKey is the rule every candidate key obeys, whatever header it comes from: it is not empty once the optional
// whitespace of RFC 9110 (space and horizontal tab) is trimmed, and it holds no control character (below 0x20, which
// takes the tab, vertical tab and form feed with it, or 0x7F). Letters of any script are fine. A candidate that
// fails is no key: the caller is keyless, as for a missing header, and the value is never logged.
func IsKey(candidate string) bool {
	var nonSpace byte

	for i := range len(candidate) {
		c := candidate[i]
		if c < minKeyByte || c == delKeyByte {
			return false
		}

		nonSpace |= c ^ ' '
	}

	return nonSpace != 0
}

// bareKey reports whether an Authorization value is a key sent without a scheme: it has no whitespace inside (a
// value such as "Basic <credentials>" names another scheme and is not a key of ours) and is not the bare word Bearer.
func bareKey(value string) (string, bool) {
	value = strings.Trim(value, " \t")
	if !IsKey(value) || strings.Contains(value, " ") || strings.EqualFold(value, bearerScheme) {
		return "", false
	}

	return value, true
}

// ParseAPIKey is the one rule that reads the API key of a request, for every route and every layer (the authentication,
// the handlers, the streams). xAPIKey is the first value of the X-API-Key header and authorization all the values of
// the Authorization header. The X-API-Key header wins; else the first Authorization value with the Bearer scheme (an
// empty value or another scheme, such as a proxy's Basic, before it does not hide it); else the first value that has
// no scheme. A value with another scheme is never a key.
func ParseAPIKey(xAPIKey string, authorization []string) (string, KeySource) {
	if IsKey(xAPIKey) {
		return xAPIKey, KeyFromXAPIKey
	}

	bare := ""

	for _, value := range authorization {
		if token, ok := BearerToken(value); ok {
			return token, KeyFromBearer
		}

		if bare == "" {
			bare, _ = bareKey(value)
		}
	}

	if bare != "" {
		return bare, KeyFromBare
	}

	return "", KeyNone
}

// APIKey extracts the API key from the request headers with [ParseAPIKey]. It returns an empty string if the request
// carries none.
func APIKey(r *http.Request) string {
	// the headers are read from the map by their canonical names (the constants are canonical), as [http.Header.Get]
	// does after canonicalising the name: no closure, no second canonicalisation
	xAPIKey := ""
	if values := r.Header[XAPIKeyHeader]; len(values) > 0 {
		xAPIKey = values[0]
	}

	key, _ := ParseAPIKey(xAPIKey, r.Header[protocol.HeaderAuthorization])

	return key
}

// StreamAPIKey is the API key of a request to a change stream. A client that can set headers sends it in X-API-Key or
// as a bearer token, so that it is in no URL and no access log. A browser EventSource cannot set headers: its key
// stays in the apiKey query parameter (the URL the bulk evaluation advertises). The header wins when both are sent; an
// Authorization header that is not a bearer token (a proxy may add one) is ignored.
func StreamAPIKey(r *http.Request) string {
	xAPIKey := ""
	if values := r.Header[XAPIKeyHeader]; len(values) > 0 {
		xAPIKey = values[0]
	}

	if key, source := ParseAPIKey(xAPIKey, r.Header[protocol.HeaderAuthorization]); source == KeyFromXAPIKey ||
		source == KeyFromBearer {
		return key
	}

	return QueryValue(r.URL.RawQuery, "apiKey")
}

// FlagSet retrieves the flagset for the given API key from the resolver
// This layer ensure that the resolver is initialized and that the API key is valid.
//
//nolint:ireturn // the seam of the HTTP layer: the core adapter and the engine clients of the tests are implementations
func FlagSet(flagsetManager service.FlagSetResolver, apiKey string) (service.FlagSet, *HTTPError) {
	if flagsetManager == nil {
		return nil, NewHTTPError(http.StatusInternalServerError, "flagset manager is not initialized")
	}

	flagset, err := flagsetManager.FlagSet(apiKey)
	if err != nil {
		return nil, NewHTTPError(http.StatusBadRequest, "error while getting flagset: "+err.Error()).WithCause(err)
	}

	return flagset, nil
}

// AuthenticatedFlagSet is [FlagSet] for a handler behind the key authentication, which accepted the key a moment
// earlier. A reload can remove the key between the two lookups: the answer is then the refusal that the
// authentication sends for a key it does not accept (401, no cause in the body), not the 400 of [FlagSet]. source is
// where the key was read from, it chooses the message of the refusal.
//
//nolint:ireturn // the seam of the HTTP layer: the core adapter and the engine clients of the tests are implementations
func AuthenticatedFlagSet(
	flagsetManager service.FlagSetResolver, apiKey string, source KeySource,
) (service.FlagSet, *HTTPError) {
	flagset, httpErr := FlagSet(flagsetManager, apiKey)
	if httpErr == nil {
		return flagset, nil
	}

	if errors.Is(httpErr, service.ErrFlagSetNotFound) || errors.Is(httpErr, service.ErrAdminKey) {
		message := RefusedKeyMessage
		if source == KeyFromBearer {
			message = RefusedBearerMessage
		}

		return nil, NewHTTPError(http.StatusUnauthorized, message).WithCause(httpErr)
	}

	return nil, httpErr
}

// AuthenticateFlagSetName resolves the name of the flag set of the API key of a stream request. It returns the context
// to give to the handler, which carries the name, and false if the key does not route to a flag set.
func AuthenticateFlagSetName(
	ctx context.Context, flagsetManager service.FlagSetResolver, apiKey string,
) (context.Context, bool) {
	name, err := flagsetManager.FlagSetName(apiKey)
	if err != nil {
		return ctx, false
	}

	logging.AddAttrs(ctx, slog.String(flagSetLogKey, name))

	return context.WithValue(ctx, resolvedFlagSetNameKey, name), true
}

// RequestFlagSetOf returns the flag set of the request. The flag set that the authentication resolved and
// handed to the handler as a parameter (nil for none: authentication off, default mode, a key that routes to none)
// is the one of the request; the API key is read from its headers only when there is none, so a request that was
// authenticated does not read it a second time.
//
//nolint:ireturn // the seam of the HTTP layer: the core adapter and the engine clients of the tests are implementations
func RequestFlagSetOf(
	r *http.Request, resolved service.FlagSet, flagsetManager service.FlagSetResolver,
) (service.FlagSet, *HTTPError) {
	if resolved != nil {
		return resolved, nil
	}

	return FlagSet(flagsetManager, APIKey(r))
}

// RequestFlagSetName returns the name of the flag set of the request, like RequestFlagSet. The name is added to the
// logs of the request when it is looked up here: the authentication did it when it resolved the name.
func RequestFlagSetName(ctx context.Context, flagsetManager service.FlagSetResolver, apiKey string) (string, error) {
	if name, ok := ctx.Value(resolvedFlagSetNameKey).(string); ok {
		return name, nil
	}

	name, err := flagsetManager.FlagSetName(apiKey)
	if err != nil {
		return name, fmt.Errorf("resolving the name of the flag set: %w", err)
	}

	logging.AddAttrs(ctx, slog.String(flagSetLogKey, name))

	return name, nil
}
