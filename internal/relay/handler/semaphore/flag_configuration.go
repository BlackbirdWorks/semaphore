package semaphore

import (
	"bytes"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"time"

	"github.com/blackbirdworks/huma-middleware/middleware/etag"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const emptyObject = "{}"

const (
	// FlagConfigErrorInvalidRequest is the error code of a request that cannot be parsed.
	FlagConfigErrorInvalidRequest FlagConfigurationError = "INVALID_REQUEST"
	// FlagConfigErrorRetrievingFlags is the error code returned when the flags cannot be retrieved.
	FlagConfigErrorRetrievingFlags FlagConfigurationError = "RETRIEVING_FLAGS_ERROR"
)

var errNotAnObject = errors.New("the flag is not encoded as a JSON object")

// FlagConfigurationAPICtrl serves the flag configuration API of the relay proxy.
type FlagConfigurationAPICtrl struct {
	flagsetManager service.FlagSetResolver
	metrics        *metric.Metrics
	tracing        tracing.Providers
	// exposeErrors puts the text of a read or decode error in the answer (the debug level).
	exposeErrors bool
}

// FlagConfigurationRequest is the request body of the flag configuration API.
type FlagConfigurationRequest struct {
	Flags []string `json:"flags" required:"false"`
}

// FlagConfigurationError is the error code returned by the flag configuration API.
type FlagConfigurationError = string

// FlagConfigurationResponse is the response body of the flag configuration API.
type FlagConfigurationResponse struct {
	Flags                       map[string]flagdef.Flag `json:"flags,omitempty"`
	EvaluationContextEnrichment map[string]any          `json:"evaluationContextEnrichment,omitempty"`
	ErrorCode                   string                  `json:"errorCode,omitempty"`
	ErrorDetails                string                  `json:"errorDetails,omitempty"`
	// stored is the encoded body, assembled from the encodings the flag set keeps; empty when the response is encoded
	// from its fields.
	stored []byte
}

// flagWithSegments is a flag of the configuration that uses segments: the flag as it is encoded, with the names of the
// segments its rules use and whether one is dynamic. No member and no key pattern is ever listed.
type flagWithSegments struct {
	flagdef.Flag

	segments       []string
	requiresServer bool
}

// FlagConfigurationInput is the request of the flag configuration endpoint.
type FlagConfigurationInput struct {
	Request

	IfNoneMatch string `doc:"The request will be processed only if ETag doesn't match." header:"If-None-Match"`
	// RawBody is the JSON document of a FlagConfigurationRequest, the handler decodes it.
	RawBody []byte `contentType:"application/json"`
}

// FlagConfigurationOutput is the response of the flag configuration endpoint.
type FlagConfigurationOutput struct {
	LastModified string `header:"Last-Modified"`
	Body         FlagConfigurationResponse
	Status       int
}

// NewAPIFlagConfiguration returns the controller that serves the flag configuration API.
func NewAPIFlagConfiguration(
	flagsetManager service.FlagSetResolver, metrics *metric.Metrics, opts ...Option,
) *FlagConfigurationAPICtrl {
	return &FlagConfigurationAPICtrl{
		flagsetManager: flagsetManager,
		metrics:        metrics,
		tracing:        TracingOf(opts),
		exposeErrors:   ExposeErrorsOf(opts),
	}
}

// StoredJSON returns the encoded body that was assembled for the request, or nil.
func (r FlagConfigurationResponse) StoredJSON() []byte { return r.stored }

// MarshalJSON encodes an answer without error with its flags member, empty when there is no flag: a provider (the
// Java one) takes an answer with no flag map for a failed refresh. An error answer has no flags.
func (r FlagConfigurationResponse) MarshalJSON() ([]byte, error) {
	if r.ErrorCode != "" || r.ErrorDetails != "" {
		type failure struct {
			ErrorCode    string `json:"errorCode,omitempty"`
			ErrorDetails string `json:"errorDetails,omitempty"`
		}

		out, err := jsonv2.Marshal(failure{ErrorCode: r.ErrorCode, ErrorDetails: r.ErrorDetails}, jsonkit.Wire())
		if err != nil {
			return nil, fmt.Errorf("encoding the configuration error: %w", err)
		}

		return out, nil
	}

	flags := r.Flags
	if flags == nil {
		flags = map[string]flagdef.Flag{}
	}

	out, err := jsonv2.Marshal(struct {
		Flags                       map[string]flagdef.Flag `json:"flags"`
		EvaluationContextEnrichment map[string]any          `json:"evaluationContextEnrichment,omitempty"`
	}{Flags: flags, EvaluationContextEnrichment: r.EvaluationContextEnrichment}, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("encoding the configuration: %w", err)
	}

	return out, nil
}

// MarshalJSON encodes the flag with its two fields added at the end.
func (f flagWithSegments) MarshalJSON() ([]byte, error) {
	data, err := jsonv2.Marshal(f.Flag, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("encoding the flag: %w", err)
	}

	extra, err := jsonv2.Marshal(struct {
		Segments                 []string `json:"segments"`
		RequiresServerEvaluation bool     `json:"requiresServerEvaluation"`
	}{Segments: f.segments, RequiresServerEvaluation: f.requiresServer}, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("encoding the segments of the flag: %w", err)
	}

	if len(data) < len(emptyObject) || data[0] != '{' || data[len(data)-1] != '}' {
		return nil, fmt.Errorf("%w: %s", errNotAnObject, data)
	}

	var out bytes.Buffer

	_, _ = out.Write(data[:len(data)-1])

	if len(data) > len(emptyObject) {
		_ = out.WriteByte(',')
	}

	_, _ = out.Write(extra[1:])

	return out.Bytes(), nil
}

// withTrackEvents states, for every flag that does not, that it tracks its events (the default of a flag). The value
// means the same to every provider, and a provider that reads the field as a plain boolean (the .NET one) would
// otherwise take a flag that says nothing as one that does not track. The map it is given is not changed: a map that
// holds a changed flag is a copy, and so is the flag.
func withTrackEvents(flags map[string]flagdef.Flag) map[string]flagdef.Flag {
	var out map[string]flagdef.Flag

	for key, flag := range flags {
		internal, ok := flag.(*flagdef.InternalFlag)
		if !ok || internal.TrackEvents != nil {
			continue
		}

		if out == nil {
			out = maps.Clone(flags)
		}

		tracked := *internal
		tracked.TrackEvents = new(true)
		out[key] = &tracked
	}

	if out == nil {
		return flags
	}

	return out
}

// withWideNumbers serves, in its refused form, every flag that holds an integer outside the 32-bit range (see
// [flagdef.InternalFlag.WideNumberRefusal]): a client built for 32 bits reads it wrongly. The map it is given is not
// changed: a map that holds a changed flag is a copy.
func withWideNumbers(flags map[string]flagdef.Flag) map[string]flagdef.Flag {
	var out map[string]flagdef.Flag

	for key, flag := range flags {
		internal, ok := flag.(*flagdef.InternalFlag)
		if !ok {
			continue
		}

		reason := internal.WideNumberRefusal()
		if reason == "" {
			continue
		}

		if out == nil {
			out = maps.Clone(flags)
		}

		out[key] = internal.RefusedInProcess(reason)
	}

	if out == nil {
		return flags
	}

	return out
}

// withSegments marks the flags that use segments. The map it is given is not changed: a map that holds a marked
// flag is a copy.
func withSegments(flags map[string]flagdef.Flag, user service.SegmentUser) map[string]flagdef.Flag {
	var out map[string]flagdef.Flag

	for key, flag := range flags {
		names, requires := user.FlagSegments(key)
		if len(names) == 0 {
			continue
		}

		if out == nil {
			out = maps.Clone(flags)
		}

		if internal, ok := flag.(*flagdef.InternalFlag); ok {
			inlined, refusal := user.FlagInProcess(key)
			if inlined != nil {
				flag = inlined.WithDefaultTracking()
			} else {
				flag = internal.WithDefaultTracking().RefusedInProcess(refusal)
			}
		}

		out[key] = flagWithSegments{Flag: flag, segments: names, requiresServer: requires}
	}

	if out == nil {
		return flags
	}

	return out
}

// Handle is the endpoint to poll if you want to get the configuration of the flags. A request that can not be
// served is answered with the FlagConfigurationResponse that describes the error.
func (h *FlagConfigurationAPICtrl) Handle(
	ctx context.Context,
	input *FlagConfigurationInput,
) (*FlagConfigurationOutput, error) {
	h.metrics.IncFlagConfigurationCall()

	ctx, span := h.tracing.Tracer().Start(ctx, "flagConfiguration")
	defer span.End()

	reqBody := new(FlagConfigurationRequest)

	err := helper.BindRawBody(input.ContentType(), input.RawBody, reqBody)
	if err != nil {
		return &FlagConfigurationOutput{
			Status:       http.StatusBadRequest,
			LastModified: "",
			Body: FlagConfigurationResponse{
				Flags:                       nil,
				EvaluationContextEnrichment: nil,
				ErrorCode:                   FlagConfigErrorInvalidRequest,
				ErrorDetails:                h.readDetails(err),
				stored:                      nil,
			},
		}, nil
	}

	flagset, httpErr := helper.AuthenticatedFlagSet(h.flagsetManager, input.APIKey(), input.KeySource())
	if httpErr != nil {
		return nil, fmt.Errorf("getting the flag set of the flag configuration: %w", httpErr)
	}

	// the tag of the answer is known from what it is made of: a request that holds it is answered with nothing built
	if tagger := flagset.Capabilities().ConfigTags; tagger != nil {
		if tag, known := tagger.ConfigTag(reqBody.Flags); known && etag.Revalidate(ctx, tag) {
			return &FlagConfigurationOutput{
				Status:       http.StatusNotModified,
				LastModified: httpDate(flagset.GetCacheRefreshDate()),
				Body: FlagConfigurationResponse{
					Flags:                       nil,
					EvaluationContextEnrichment: nil,
					ErrorCode:                   "",
					ErrorDetails:                "",
					stored:                      nil,
				},
			}, nil
		}
	}

	// the flags are encoded once for the flag set: the body is assembled from those encodings
	if out, listed, built := storedConfiguration(flagset, reqBody.Flags); built {
		noteConfigurationSize(span, listed)

		return out, nil
	}

	flags, err := flagset.GetFlagsFromCache()
	if err != nil {
		return &FlagConfigurationOutput{
			Status:       http.StatusInternalServerError,
			LastModified: "",
			Body: FlagConfigurationResponse{
				Flags:                       nil,
				EvaluationContextEnrichment: nil,
				ErrorCode:                   FlagConfigErrorRetrievingFlags,
				ErrorDetails:                h.retrievalDetails(err),
				stored:                      nil,
			},
		}, nil
	}

	// filter if we have a list of flags in the request.
	if len(reqBody.Flags) > 0 {
		tmpFlags := map[string]flagdef.Flag{}

		for _, flagKey := range reqBody.Flags {
			if _, ok := flags[flagKey]; ok {
				tmpFlags[flagKey] = flags[flagKey]
			}
		}

		flags = tmpFlags
	}

	flags = withTrackEvents(flags)
	flags = withWideNumbers(flags)

	if user := flagset.Capabilities().Segments; user != nil {
		flags = withSegments(flags, user)
	}

	noteConfigurationSize(span, len(flags))

	return encodedConfiguration(flagset, flags), nil
}

// encodedConfiguration is the answer for the flags, encoded before the status is chosen: a value that cannot be encoded
// is an error answer, not a failure inside the response writer.
func encodedConfiguration(flagset service.FlagSet, flags map[string]flagdef.Flag) *FlagConfigurationOutput {
	answer := FlagConfigurationResponse{
		EvaluationContextEnrichment: flagset.GetEvaluationContextEnrichment(),
		Flags:                       flags,
		ErrorCode:                   "",
		ErrorDetails:                "",
		stored:                      nil,
	}

	body, err := jsonkit.MarshalWireLine(answer)
	if err != nil {
		return &FlagConfigurationOutput{
			Status:       http.StatusInternalServerError,
			LastModified: "",
			Body: FlagConfigurationResponse{
				Flags:                       nil,
				EvaluationContextEnrichment: nil,
				ErrorCode:                   FlagConfigErrorRetrievingFlags,
				ErrorDetails:                "impossible to encode the flag configuration",
				stored:                      nil,
			},
		}
	}

	answer.stored = body

	return &FlagConfigurationOutput{
		Status:       http.StatusOK,
		LastModified: httpDate(flagset.GetCacheRefreshDate()),
		Body:         answer,
	}
}

// noteConfigurationSize adds the number of flags of the answer to the span, when the span records.
func noteConfigurationSize(span trace.Span, size int) {
	if span.IsRecording() {
		span.SetAttributes(attribute.Int("flagConfiguration.configurationSize", size))
	}
}

// storedConfiguration answers from the encodings the flag set keeps: the answer, the number of flags in it, and whether
// the flag set could build it.
func storedConfiguration(flagset service.FlagSet, keys []string) (*FlagConfigurationOutput, int, bool) {
	bodier := flagset.Capabilities().ConfigBodies
	if bodier == nil {
		return nil, 0, false
	}

	body, listed, built := bodier.ConfigBody(keys)
	if !built {
		return nil, 0, false
	}

	return &FlagConfigurationOutput{
		Status:       http.StatusOK,
		LastModified: httpDate(flagset.GetCacheRefreshDate()),
		Body: FlagConfigurationResponse{
			Flags:                       nil,
			EvaluationContextEnrichment: nil,
			ErrorCode:                   "",
			ErrorDetails:                "",
			stored:                      body,
		},
	}, listed, true
}

// httpDate is the value of a Last-Modified header: an HTTP date in GMT, and empty (no header) when the store reported
// no date, never the clock of this process.
func httpDate(when time.Time) string {
	if when.IsZero() {
		return ""
	}

	return when.UTC().Format(http.TimeFormat)
}

// retrievalDetails is the errorDetails of a flag configuration that could not be read from the cache: the cause only
// at the debug level.
func (h *FlagConfigurationAPICtrl) retrievalDetails(err error) string {
	if h.exposeErrors {
		return fmt.Sprintf("impossible to retrieve flag configuration: %s", err)
	}

	return "impossible to retrieve flag configuration"
}

// readDetails is the errorDetails of a request body that could not be read: the cause only at the debug level.
func (h *FlagConfigurationAPICtrl) readDetails(err error) string {
	return "impossible to read request body: " + helper.ErrorText(err, h.exposeErrors)
}
