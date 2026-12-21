package middleware

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/blackbirdworks/huma-middleware/middleware/etag"
	"github.com/danielgtaylor/huma/v2"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// The bodies of the refusals, as the JSON encoder writes them: a refusal sends a constant, it builds nothing (no
// error value, no formatted message, no encoder). The messages are part of the API; the tests pin them.
const (
	// refusedKey is the refusal of a key sent in X-API-Key that is not accepted.
	refusedKey = `{"message":"` + helper.RefusedKeyMessage + `"}` + "\n"
	// refusedBearer is the refusal of a bearer token that is not accepted.
	refusedBearer = `{"message":"` + helper.RefusedBearerMessage + `"}` + "\n"
	// refusedMissing is the refusal of a request without a key where one is required.
	refusedMissing = `{"message":"missing value in request header"}` + "\n"
	// refusedInvalid is the refusal of an Authorization header that holds no bearer token.
	refusedInvalid = `{"message":"invalid value in request header"}` + "\n"
)

// ErrNoResolver is returned by [NewResolvingKeyAuth] for a configuration without a [KeyAuthConfig.Resolve].
var ErrNoResolver = errors.New("the key authentication has no resolver")

// KeyAuthConfig defines the configuration of the API key authentication.
type KeyAuthConfig struct {
	// Validator reports whether the key is accepted. It returns the context to give to the handler, which may
	// carry values resolved while validating the key.
	Validator func(ctx context.Context, key string) (context.Context, bool)
	// Resolve is Validator for a handler that takes the flag set of the key as a parameter: it returns the flag set
	// that the key routes to (nil when the key is accepted and routes to none), and whether the key is accepted.
	Resolve func(key string) (service.FlagSet, bool)
	// Skipper reports that the requests need no authentication.
	Skipper func() bool
	// MaxKeyLen returns the length of the longest configured key (0 means no bound). Candidates longer than it are
	// passed straight to Resolve or Validator without scanning them in helper.IsKey.
	MaxKeyLen func() int
	// AllowAnonymous makes the Validator decide a request that carries no key at all: it is called with an empty
	// key. A request with a key, right or wrong, is never given to it that way.
	AllowAnonymous bool
}

// KeyAuth is the middleware that authenticates a request with the API key of its X-API-Key header, or else with
// the bearer token of its Authorization header. A request that is refused gets a 401 and a {"message": ...} body.
// It has two entry points that share the same rules: [KeyAuth.HTTP] for a [http.Handler], [KeyAuth.Huma] for a
// huma operation.
type KeyAuth struct {
	cfg KeyAuthConfig
}

// ResolvingKeyAuth is a [KeyAuth] that has a [KeyAuthConfig.Resolve], so that it can hand the flag set of the key to
// a handler. The resolver is checked once, when it is built, and not by each request.
type ResolvingKeyAuth struct {
	KeyAuth
}

// resolution is the outcome of [ResolvingKeyAuth.resolveParsed]: the flag set of an accepted key, or the refusal body.
type resolution struct {
	flagset service.FlagSet
	refusal string
}

// NewKeyAuth returns the authentication middleware of the configuration.
func NewKeyAuth(cfg KeyAuthConfig) KeyAuth { return KeyAuth{cfg: cfg} }

// NewResolvingKeyAuth returns the authentication middleware of the configuration, or [ErrNoResolver] when the
// configuration has no Resolve.
func NewResolvingKeyAuth(cfg KeyAuthConfig) (ResolvingKeyAuth, error) {
	if cfg.Resolve == nil {
		return ResolvingKeyAuth{}, ErrNoResolver
	}

	return ResolvingKeyAuth{KeyAuth{cfg: cfg}}, nil
}

// AllowsAnonymous reports whether a request without a key reaches the validator: the operations behind this
// middleware are documented with an optional key.
func (k KeyAuth) AllowsAnonymous() bool { return k.cfg.AllowAnonymous }

// HTTP is the entry point for a [http.Handler].
func (k KeyAuth) HTTP() Func {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if k.skipped() {
				next.ServeHTTP(w, r)

				return
			}

			// the headers are read from the map by their canonical names (the constants are canonical), as
			// [http.Header.Get] and [http.Header.Values] do after canonicalising the name.
			key, source, hasAuth := parseCredentials(
				firstValue(r.Header[helper.XAPIKeyHeader]),
				r.Header[protocol.HeaderAuthorization],
				k.maxKeyLen(),
			)

			ctx, refusal := k.authenticateParsed(r.Context(), key, source, hasAuth)
			if refusal != "" {
				helper.WriteRefusal(w, r, http.StatusUnauthorized, refusal)

				return
			}

			if ctx != r.Context() {
				r = r.WithContext(ctx)
			}

			next.ServeHTTP(w, r)
		})
	}
}

// Resolved is the entry point for a handler that takes the flag set of the key as a parameter: the request is not
// copied to carry it in a context. The flag set is nil when no authentication is needed or the key routes to none.
func (k ResolvingKeyAuth) Resolved(
	handler func(http.ResponseWriter, *http.Request, service.FlagSet) error, exposeError bool,
) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var auth resolution

		if !k.skipped() {
			key, source, hasAuth := parseCredentials(
				firstValue(r.Header[helper.XAPIKeyHeader]),
				r.Header[protocol.HeaderAuthorization],
				k.maxKeyLen(),
			)

			auth = k.resolveParsed(key, source, hasAuth)
			if auth.refusal != "" {
				helper.WriteRefusal(w, r, http.StatusUnauthorized, auth.refusal)

				return
			}
		}

		err := handler(w, r, auth.flagset)
		if err != nil {
			helper.HandleError(w, r, err, exposeError)
		}
	})
}

// firstValue returns the first of the values of a header, "" for none, as [http.Header.Get] does.
func firstValue(values []string) string {
	if len(values) == 0 {
		return ""
	}

	return values[0]
}

// Huma is the entry point for a huma operation, it only uses the huma.Context interface.
func (k KeyAuth) Huma() func(huma.Context, func(huma.Context)) { return k.chain(serveAuthenticated) }

// skipped reports that the request needs no authentication. It is asked before any header is read.
func (k KeyAuth) skipped() bool { return k.cfg.Skipper != nil && k.cfg.Skipper() }

// maxKeyLen returns the configured upper bound on key length, or 0 when unset.
func (k KeyAuth) maxKeyLen() int {
	if k.cfg.MaxKeyLen == nil {
		return 0
	}

	return k.cfg.MaxKeyLen()
}

// HumaKeyOnly is [KeyAuth.Huma] for an operation whose handler does not read what the authentication resolved: the
// key is checked with [KeyAuthConfig.Resolve] and the request goes on as it is, with no context derived from it.
func (k ResolvingKeyAuth) HumaKeyOnly() func(huma.Context, func(huma.Context)) {
	return k.keyOnly(func(_ context.Context, hctx huma.Context, next func(huma.Context)) { next(hctx) })
}

// HumaKeyOnlyValidated is [ResolvingKeyAuth.HumaKeyOnly] followed by the validator of [etag] under policy, in one
// middleware: the context that the handler sees is the one the validator derives, and the authentication adds none.
func (k ResolvingKeyAuth) HumaKeyOnlyValidated(policy etag.Policy) func(huma.Context, func(huma.Context)) {
	return k.keyOnly(policy.Serve)
}

// keyOnly checks the key with [KeyAuthConfig.Resolve] and gives the request, as it is, to serve.
func (k ResolvingKeyAuth) keyOnly(
	serve func(context.Context, huma.Context, func(huma.Context)),
) func(huma.Context, func(huma.Context)) {
	return func(hctx huma.Context, next func(huma.Context)) {
		if k.skipped() {
			serve(hctx.Context(), hctx, next)

			return
		}

		key, source, hasAuth := humaParseCredentials(hctx, k.maxKeyLen())

		if refusal := k.resolveParsed(key, source, hasAuth).refusal; refusal != "" {
			refuseHuma(hctx, refusal)

			return
		}

		serve(hctx.Context(), hctx, next)
	}
}

// resolveParsed is authenticateParsed for [ResolvingKeyAuth.Resolved].
func (k ResolvingKeyAuth) resolveParsed(key string, source helper.KeySource, hasAuth bool) resolution {
	// the X-API-Key header takes precedence: a key that is refused is not tried again as a bearer token.
	if source == helper.KeyFromXAPIKey {
		if out, ok := k.cfg.Resolve(key); ok {
			return resolution{flagset: out}
		}

		return resolution{refusal: refusedKey}
	}

	if source != helper.KeyFromBearer {
		refusal := missingOrInvalid(hasAuth)
		if k.cfg.AllowAnonymous && refusal == refusedMissing {
			if out, ok := k.cfg.Resolve(""); ok {
				return resolution{flagset: out}
			}
		}

		return resolution{refusal: refusal}
	}

	out, ok := k.cfg.Resolve(key)
	if !ok {
		return resolution{refusal: refusedBearer}
	}

	return resolution{flagset: out}
}

// serveAuthenticated gives the handler of an operation without a validator the request as it is, or with the context
// that the authentication resolved.
func serveAuthenticated(ctx context.Context, hctx huma.Context, next func(huma.Context)) {
	if ctx != hctx.Context() {
		hctx = huma.WithContext(hctx, ctx)
	}

	next(hctx)
}

// chain is the entry point of a huma operation: serve gives the request to the next handler of the operation, with
// the context that the authentication resolved.
func (k KeyAuth) chain(
	serve func(context.Context, huma.Context, func(huma.Context)),
) func(huma.Context, func(huma.Context)) {
	return func(hctx huma.Context, next func(huma.Context)) {
		if k.skipped() {
			serve(hctx.Context(), hctx, next)

			return
		}

		key, source, hasAuth := humaParseCredentials(hctx, k.maxKeyLen())

		ctx, refusal := k.authenticateParsed(hctx.Context(), key, source, hasAuth)
		if refusal != "" {
			refuseHuma(hctx, refusal)

			return
		}

		serve(ctx, hctx, next)
	}
}

// overLimit reports whether candidate is strictly longer than maxLen when a positive bound is known.
func overLimit(candidate string, maxLen int) bool {
	return maxLen > 0 && len(candidate) > maxLen
}

// parseCredentials extracts an X-API-Key or Bearer token in one pass. Candidates longer than maxLen (when positive)
// bypass helper.IsKey so they are refused in O(1) by the key lookup instead of being scanned byte by byte.
func parseCredentials(xAPIKey string, authorization []string, maxLen int) (string, helper.KeySource, bool) {
	if xAPIKey != "" && (overLimit(xAPIKey, maxLen) || helper.IsKey(xAPIKey)) {
		return xAPIKey, helper.KeyFromXAPIKey, len(authorization) > 0
	}

	for _, value := range authorization {
		if helper.HasBearerPrefix(value) {
			token := value[len(protocol.BearerPrefix):]
			if overLimit(token, maxLen) || helper.IsKey(token) {
				return token, helper.KeyFromBearer, true
			}
		}
	}

	return "", helper.KeyNone, len(authorization) > 0
}

// humaParseCredentials reads the key of a huma request once: X-API-Key first, then the first Authorization header,
// and only scans all headers via EachHeader when neither matched.
func humaParseCredentials(hctx huma.Context, maxLen int) (string, helper.KeySource, bool) {
	xAPIKey := hctx.Header(helper.XAPIKeyHeader)
	if xAPIKey != "" && (overLimit(xAPIKey, maxLen) || helper.IsKey(xAPIKey)) {
		return xAPIKey, helper.KeyFromXAPIKey, false
	}

	first := hctx.Header(protocol.HeaderAuthorization)
	if helper.HasBearerPrefix(first) {
		token := first[len(protocol.BearerPrefix):]
		if overLimit(token, maxLen) || helper.IsKey(token) {
			return token, helper.KeyFromBearer, true
		}
	}

	authorization := headerValues(hctx, protocol.HeaderAuthorization)

	return parseCredentials("", authorization, maxLen)
}

// refuseHuma answers a huma request with the refusal. The request is refused before huma reads its parameters or its
// body, and the body is not read after it: on HTTP/1 the connection is closed instead of drained.
func refuseHuma(hctx huma.Context, refusal string) {
	if hctx.Version().ProtoMajor == 1 &&
		helper.HasBody(hctx.Header("Content-Length"), hctx.Header("Transfer-Encoding")) {
		hctx.SetHeader("Connection", "close")
	}
	// the headers first: setting the status sends them.
	hctx.SetHeader(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	hctx.SetStatus(http.StatusUnauthorized)
	_, _ = io.WriteString(hctx.BodyWriter(), refusal)
}

// headerValues returns all the values of a header of a huma request.
func headerValues(hctx huma.Context, name string) []string {
	var out []string

	hctx.EachHeader(func(n, v string) {
		if strings.EqualFold(n, name) {
			out = append(out, v)
		}
	})

	return out
}

// authenticateParsed returns the context to give to the handler, or the body of the refusal (empty when the request is
// accepted).
func (k KeyAuth) authenticateParsed(
	ctx context.Context, key string, source helper.KeySource, hasAuth bool,
) (context.Context, string) {
	// the X-API-Key header takes precedence: a key that is refused is not tried again as a bearer token.
	if source == helper.KeyFromXAPIKey {
		if out, ok := k.cfg.Validator(ctx, key); ok {
			return out, ""
		}

		return ctx, refusedKey
	}

	if source != helper.KeyFromBearer {
		refusal := missingOrInvalid(hasAuth)
		if k.cfg.AllowAnonymous && refusal == refusedMissing {
			if out, ok := k.cfg.Validator(ctx, ""); ok {
				return out, ""
			}
		}

		return ctx, refusal
	}

	out, ok := k.cfg.Validator(ctx, key)
	if !ok {
		return ctx, refusedBearer
	}

	return out, ""
}

// missingOrInvalid returns the refusal for a request that carried neither an X-API-Key nor a bearer token.
func missingOrInvalid(hasAuth bool) string {
	if !hasAuth {
		return refusedMissing
	}

	return refusedInvalid
}
