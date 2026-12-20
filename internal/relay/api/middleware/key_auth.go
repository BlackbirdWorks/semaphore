package middleware

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/blackbirdworks/huma-middleware/middleware/etag"
	"github.com/danielgtaylor/huma/v2"

	"github.com/blackbirdworks/semaphore/internal/errlog"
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

// resolution is the outcome of [KeyAuth.resolve]: the flag set of an accepted key, or the body of the refusal.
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
			ctx, refusal := k.authenticate(r.Context(), firstValue(r.Header[helper.XAPIKeyHeader]),
				r.Header[protocol.HeaderAuthorization])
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
			auth = k.resolve(firstValue(r.Header[helper.XAPIKeyHeader]), r.Header[protocol.HeaderAuthorization])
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

		var first [1]string

		xAPIKey, authorization := humaCredentials(hctx, &first)

		if refusal := k.resolve(xAPIKey, authorization).refusal; refusal != "" {
			refuseHuma(hctx, refusal)

			return
		}

		serve(hctx.Context(), hctx, next)
	}
}

// resolve is authenticate for [ResolvingKeyAuth.Resolved].
func (k ResolvingKeyAuth) resolve(xAPIKey string, authorization []string) resolution {
	key, source := helper.ParseAPIKey(xAPIKey, authorization)
	// the X-API-Key header takes precedence: a key that is refused is not tried again as a bearer token.
	if source == helper.KeyFromXAPIKey {
		if out, ok := k.cfg.Resolve(key); ok {
			return resolution{flagset: out}
		}

		return resolution{refusal: refusedKey}
	}

	if source != helper.KeyFromBearer {
		refusal := noBearerRefusal(authorization)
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

		var first [1]string

		xAPIKey, authorization := humaCredentials(hctx, &first)

		ctx, refusal := k.authenticate(hctx.Context(), xAPIKey, authorization)
		if refusal != "" {
			refuseHuma(hctx, refusal)

			return
		}

		serve(ctx, hctx, next)
	}
}

// humaCredentials reads the key of a huma request: the X-API-Key header when it is a key, else (a request without
// one, or with a value that is no key) the Authorization headers. The first one holds the bearer token of nearly
// every request: it is the answer, and the others are collected only when it is not.
// first is the room of the one value, on the stack of the caller.
func humaCredentials(hctx huma.Context, first *[1]string) (string, []string) {
	xAPIKey := hctx.Header(helper.XAPIKeyHeader)
	if helper.IsKey(xAPIKey) {
		return xAPIKey, nil
	}

	first[0] = hctx.Header(protocol.HeaderAuthorization)
	if _, ok := helper.BearerToken(first[0]); ok {
		return xAPIKey, first[:]
	}

	return xAPIKey, headerValues(hctx, protocol.HeaderAuthorization)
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
	errlog.Debug(hctx.Context(), "WriteString", errlog.Err(io.WriteString(hctx.BodyWriter(), refusal)))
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

// authenticate returns the context to give to the handler, or the body of the refusal (empty when the request is
// accepted). xAPIKey is the value of the X-API-Key header, authorization all the values of the Authorization header
// (not needed when xAPIKey is not empty).
func (k KeyAuth) authenticate(
	ctx context.Context, xAPIKey string, authorization []string,
) (context.Context, string) {
	key, source := helper.ParseAPIKey(xAPIKey, authorization)
	// the X-API-Key header takes precedence: a key that is refused is not tried again as a bearer token.
	if source == helper.KeyFromXAPIKey {
		if out, ok := k.cfg.Validator(ctx, key); ok {
			return out, ""
		}

		return ctx, refusedKey
	}

	if source != helper.KeyFromBearer {
		refusal := noBearerRefusal(authorization)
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

// noBearerRefusal is the refusal of a request whose key [helper.ParseAPIKey] did not read as an X-API-Key or a bearer
// token: a request without any Authorization header is missing its key, one with a value of another kind (a key without
// a scheme included: the authentication takes the Bearer scheme only) holds an invalid one.
func noBearerRefusal(authorization []string) string {
	if len(authorization) == 0 {
		return refusedMissing
	}

	return refusedInvalid
}
