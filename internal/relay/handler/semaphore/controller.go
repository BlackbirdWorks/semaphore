package semaphore

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// DefaultCollectorMaxBodyBytes is the default largest body of the data collector (16 MiB). An official provider
// flushes at 10000 pending events and keeps at most twice that after a failed flush: 20000 events of about 800 bytes.
const DefaultCollectorMaxBodyBytes int64 = 16 << 20

// DefaultCollectorMaxInFlightBytes is the default most bytes of data collector bodies decoded and handled at one time
// (32 MiB):
// two bodies of the default limit, or many of the usual size.
const DefaultCollectorMaxInFlightBytes int64 = 32 << 20

// compile-time check of the interface implemented by the type.
var _ huma.Resolver = (*Request)(nil)

// Option customizes a controller of this package.
type Option func(*options)

// options is what the options of a controller choose.
type options struct {
	providers tracing.Providers
	// maxBodyBytes is the largest request body of an evaluation; zero is [helper.DefaultEvaluationMaxBodyBytes].
	maxBodyBytes int64
	// exposeErrors puts the text of the errors that name internal values in the answers (the debug level).
	exposeErrors bool
	// allowContextDateTime keeps the currentDateTime that a client sends in its context.
	allowContextDateTime bool
}

// RawHandler is the handler of an endpoint that is served without huma: it reads the request and writes the
// response itself, and returns the error to send when it did not write the response.
type RawHandler interface {
	Handler(w http.ResponseWriter, r *http.Request) error
}

// Request holds what the typed handlers read from the request besides their parameters: the API key and the
// content type of the body. huma fills it (it is not part of the description of the API).
type Request struct {
	apiKey      string
	contentType string
	source      helper.KeySource
}

// LevelCheck tells whether a log level is on, from the logger of the relay, without building the logger of a request
// (the request logger is built the first time it is asked for, and a record that the level drops would have built it
// for nothing). The zero value says every level is on, so that a handler built without one logs as before.
type LevelCheck func(ctx context.Context, level slog.Level) bool

// WithAllowContextDateTime lets the currentDateTime of the context of a request move the clock of its evaluation. Off
// by default: a caller must not be able to open a scheduled rollout early.
func WithAllowContextDateTime(allow bool) Option {
	return func(o *options) { o.allowContextDateTime = allow }
}

// AllowContextDateTimeOf applies the options and returns whether they keep the currentDateTime of a request.
func AllowContextDateTimeOf(opts []Option) bool {
	return optionsOf(opts).allowContextDateTime
}

// WithExposeErrors sets whether the answers carry the text of the errors of reading the request and of the evaluation
// (the debug level of the server). It is off by default: the text of a network read or of a bucketing key path is
// internal.
func WithExposeErrors(expose bool) Option {
	return func(o *options) { o.exposeErrors = expose }
}

// ExposeErrorsOf applies the options and returns whether they expose the text of the errors, false by default.
func ExposeErrorsOf(opts []Option) bool {
	return optionsOf(opts).exposeErrors
}

// WithMaxBodyBytes sets the largest request body of an evaluation route (a body over it is refused with 413 and is not
// read past the limit); zero or less is [helper.DefaultEvaluationMaxBodyBytes].
func WithMaxBodyBytes(limit int64) Option {
	return func(o *options) { o.maxBodyBytes = limit }
}

// WithTracing gives a controller the providers its spans are started from (the ones the server was given). Without it
// the controller starts spans that record nothing: it never reads the global provider of OpenTelemetry.
func WithTracing(providers tracing.Providers) Option {
	return func(o *options) { o.providers = providers }
}

// TracingOf applies the options and returns the providers they chose, the zero value (tracing off) by default. A
// controller of another package that takes these options reads them with it.
func TracingOf(opts []Option) tracing.Providers {
	return optionsOf(opts).providers
}

// MaxBodyBytesOf applies the options and returns the largest request body they chose, zero by default.
func MaxBodyBytesOf(opts []Option) int64 {
	return optionsOf(opts).maxBodyBytes
}

func optionsOf(opts []Option) options {
	var chosen options

	for _, opt := range opts {
		opt(&chosen)
	}

	return chosen
}

// NewRequest returns the Request of a request with the API key and the content type.
func NewRequest(apiKey, contentType string) Request {
	return Request{apiKey: apiKey, contentType: contentType}
}

// Resolve implements huma.Resolver.
func (r *Request) Resolve(ctx huma.Context) []error {
	r.apiKey, r.source = apiKeyOf(ctx)
	r.contentType = ctx.Header(protocol.HeaderContentType)

	return nil
}

// APIKey returns the API key of the request.
func (r *Request) APIKey() string { return r.apiKey }

// KeySource returns where the API key of the request was read from.
func (r *Request) KeySource() helper.KeySource { return r.source }

// ContentType returns the content type of the body of the request.
func (r *Request) ContentType() string { return r.contentType }

// BodyOpts configures an operation that reads its own body: huma reads the bytes (the handler decodes them, so
// the error bodies stay the ones of the relay proxy). The read stops at maxBodyBytes and the answer is 413; zero or
// less means no size limit. The read is also bound by readTimeout (the read timeout of the server): a slow or
// stalled upload ends.
//
// A readTimeout of zero or less means no bound: it is not the default (the server uses 30 seconds), an operator
// who disabled the read timeout of the server asked for it.
func BodyOpts(operation *huma.Operation, readTimeout time.Duration, maxBodyBytes int64) {
	operation.MaxBodyBytes = maxBodyBytes
	if maxBodyBytes <= 0 {
		operation.MaxBodyBytes = -1
	}

	operation.BodyReadTimeout = readTimeout
	if readTimeout <= 0 {
		operation.BodyReadTimeout = -1
	}

	operation.SkipValidateBody = true
	operation.SkipValidateParams = true
}

// On reports whether level is logged.
func (c LevelCheck) On(ctx context.Context, level slog.Level) bool {
	return c == nil || c(ctx, level)
}

// apiKeyOf reads the API key of a huma request with the one rule of the authentication ([helper.ParseAPIKey]):
// X-API-Key first, then the first Authorization header, and all Authorization headers only when neither matched.
func apiKeyOf(ctx huma.Context) (string, helper.KeySource) {
	if xAPIKey := ctx.Header(helper.XAPIKeyHeader); helper.IsKey(xAPIKey) {
		return xAPIKey, helper.KeyFromXAPIKey
	}

	first := ctx.Header(protocol.HeaderAuthorization)
	if token, ok := helper.BearerToken(first); ok {
		return token, helper.KeyFromBearer
	}

	var values []string

	ctx.EachHeader(func(name, value string) {
		if strings.EqualFold(name, protocol.HeaderAuthorization) {
			values = append(values, value)
		}
	})

	return helper.ParseAPIKey("", values)
}
