package semaphore

import (
	"errors"
	"fmt"
	"mime"
	"net/http"
	"slices"
	"strings"

	"go.opentelemetry.io/otel/attribute"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/flagspec/flagcheck"
	"github.com/blackbirdworks/semaphore/flagspec/flagfile"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/pkgs/boundedio"
	"github.com/blackbirdworks/semaphore/pkgs/bytesize"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	// DefaultMaxJSONBodySize is the default maximum size of a JSON body (1 MiB).
	DefaultMaxJSONBodySize int64 = 1 << 20
	// DefaultMaxYAMLBodySize is the default maximum size of a YAML body (64 KiB).
	DefaultMaxYAMLBodySize int64 = 64 << 10
	// DefaultMaxTOMLBodySize is the default maximum size of a TOML body (64 KiB).
	DefaultMaxTOMLBodySize int64 = 64 << 10
)

// ValidateFlagsLimits are the maximum sizes in bytes of the body of the validate flags endpoint, by format.
// A zero limit means that the default is used, the limits are not negative.
type ValidateFlagsLimits struct {
	// MaxJSONBodySize is the maximum size of a JSON body.
	MaxJSONBodySize int64
	// MaxYAMLBodySize is the maximum size of a YAML body.
	MaxYAMLBodySize int64
	// MaxTOMLBodySize is the maximum size of a TOML body.
	MaxTOMLBodySize int64
}

// WithDefaults returns a copy where the unset (zero) limits are replaced by their default.
func (l ValidateFlagsLimits) WithDefaults() ValidateFlagsLimits {
	if l.MaxJSONBodySize == 0 {
		l.MaxJSONBodySize = DefaultMaxJSONBodySize
	}

	if l.MaxYAMLBodySize == 0 {
		l.MaxYAMLBodySize = DefaultMaxYAMLBodySize
	}

	if l.MaxTOMLBodySize == 0 {
		l.MaxTOMLBodySize = DefaultMaxTOMLBodySize
	}

	return l
}

// ValidateFlags is the controller for the /admin/v1/flags/validate endpoint.
type ValidateFlags struct {
	tracing tracing.Providers
	metrics *metric.Metrics
	version string
	limits  ValidateFlagsLimits
}

// FlagValidationError is the validation error of a single flag.
type FlagValidationError struct {
	Flag    string `example:"my-flag"              json:"flag"`
	Message string `example:"missing default rule" json:"message"`
}

// FlagValidationResponse is the response of the validate flags endpoint.
type FlagValidationResponse struct {
	Version string                `example:"v1.0.0" json:"version"`
	Errors  []FlagValidationError `json:"errors"`
	Valid   bool                  `json:"valid"`
}

// NewValidateFlags initializes the controller for the /admin/v1/flags/validate endpoint.
// The unset (zero) limits are replaced by their default.
func NewValidateFlags(
	version string, metrics *metric.Metrics, limits ValidateFlagsLimits, opts ...Option,
) *ValidateFlags {
	return &ValidateFlags{
		version: version, metrics: metrics, limits: limits.WithDefaults(), tracing: TracingOf(opts),
	}
}

// Handler validates a flag file without loading it in the relay proxy.
func (h *ValidateFlags) Handler(w http.ResponseWriter, r *http.Request) error {
	outcome, err := h.validate(w, r)
	h.metrics.IncValidateFlags(outcome)

	return err
}

// caseVariantErrors is what the relay refuses in a TOML file that the parser accepted: a flag with two keys of one
// field that differ only in case. The text is the one of the relay.
func caseVariantErrors(data []byte, format string) []FlagValidationError {
	if !strings.EqualFold(format, "toml") {
		return nil
	}

	keys, ok := errors.AsType[*flagcheck.CaseVariantKeyError](flagcheck.CheckTOMLKeys(data))
	if !ok {
		return nil
	}

	return []FlagValidationError{{Flag: keys.Flag, Message: keys.Error()}}
}

// loaderErrors is what the loader of the relay refuses in a file that the engine's validation accepted (an integer
// above int64 in a variation): validation and serving agree. A file with other problems is reported by those first.
func loaderErrors(data []byte, format string, found int) []FlagValidationError {
	if found > 0 {
		return nil
	}

	err := flagfile.ServingProblem(data, format)
	if err == nil {
		return nil
	}

	// the flag that holds the refused value is named by the problem of the check
	flag := ""

	invalid, ok := errors.AsType[*flagspec.ValidationError](err)
	if ok && len(invalid.Problems) > 0 {
		flag = invalid.Problems[0].Name
	}

	return []FlagValidationError{{Flag: flag, Message: err.Error()}}
}

// validate runs the validation and returns the outcome used for the metric alongside the handler error.
func (h *ValidateFlags) validate(w http.ResponseWriter, r *http.Request) (string, error) {
	const outcomeError = metric.ValidateFlagsOutcomeError

	format, maxSize, ok := h.formatFromContentType(r.Header.Get(protocol.HeaderContentType))
	if !ok {
		return outcomeError, fmt.Errorf("checking the content type of the flags to validate: %w", helper.NewHTTPError(
			http.StatusUnsupportedMediaType,
			"unsupported or missing Content-Type, use application/json, application/yaml or application/toml",
		))
	}

	if r.ContentLength > maxSize {
		return outcomeError, fmt.Errorf(
			"checking the size of the flags to validate: %w",
			helper.NewHTTPError(http.StatusRequestEntityTooLarge, tooLargeMessage(maxSize, format)),
		)
	}

	data, err := boundedio.ReadBody(w, r.Body, maxSize)
	if err != nil {
		if boundedio.TooLarge(err) {
			return outcomeError, fmt.Errorf(
				"reading the flags to validate: %w",
				helper.NewHTTPError(http.StatusRequestEntityTooLarge, tooLargeMessage(maxSize, format)),
			)
		}

		return outcomeError, fmt.Errorf(
			"reading the flags to validate: %w",
			helper.NewHTTPError(http.StatusBadRequest, "impossible to read the request body"),
		)
	}

	_, span := h.tracing.Tracer().Start(r.Context(), "validateFlags")
	defer span.End()

	flags, err := flagfile.ParseConfig(data, format)

	// the names that the file writes twice come first, then what the engine rejects. A YAML or TOML file that repeats
	// a name does not decode: it is reported by its repeats, and by what else is wrong with it, not as an unparseable
	// body
	duplicates := flagfile.DuplicateNames(data, format)
	problems := slices.Concat(duplicates, flagfile.ValidateFlags(flags))
	parseProblem := flagfile.ParseProblem(err, format, duplicates)

	if err != nil && len(duplicates) == 0 {
		return outcomeError, fmt.Errorf(
			"decoding the flags to validate: %w",
			helper.NewHTTPError(http.StatusBadRequest, err.Error()),
		)
	}

	resp := FlagValidationResponse{
		Version: h.version,
		Valid:   true,
		Errors:  make([]FlagValidationError, 0),
	}
	for _, flagErr := range problems {
		resp.Errors = append(resp.Errors, FlagValidationError{
			Flag:    flagErr.Flag,
			Message: flagErr.Err.Error(),
		})
	}

	if parseProblem != nil {
		resp.Errors = append(resp.Errors, FlagValidationError{Message: parseProblem.Error()})
	}

	if err == nil {
		resp.Errors = append(resp.Errors, caseVariantErrors(data, format)...)
		resp.Errors = append(resp.Errors, loaderErrors(data, format, len(problems))...)
	}

	span.SetAttributes(
		attribute.Int("validateFlags.flagCount", len(flags)),
		attribute.Int("validateFlags.invalidCount", len(resp.Errors)),
	)

	status := http.StatusOK
	outcome := metric.ValidateFlagsOutcomeValid

	if len(resp.Errors) > 0 {
		resp.Valid = false
		status = http.StatusUnprocessableEntity
		outcome = metric.ValidateFlagsOutcomeInvalid
	}

	werr := helper.WriteJSON(w, status, resp)
	if werr != nil {
		return outcome, fmt.Errorf("writing the validation response: %w", werr)
	}

	return outcome, nil
}

// formatFromContentType returns the flag file format matching the content type and the maximum
// size of the body for this format.
// tooLargeMessage is the error message returned when the body exceeds the limit of its format.
func tooLargeMessage(maxSize int64, format string) string {
	// limits are validated as non-negative, the conversion cannot overflow.
	//nolint:gosec // G115: limits are validated as non-negative, so uint64(maxSize) cannot overflow
	size := bytesize.FormatIEC(uint64(maxSize))

	return fmt.Sprintf("request body too large (max %s for %s)", size, format)
}

func (h *ValidateFlags) formatFromContentType(contentType string) (string, int64, bool) {
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return "", 0, false
	}

	switch mediaType {
	case "application/json":
		return "json", h.limits.MaxJSONBodySize, true
	case "application/yaml", "application/x-yaml", "text/yaml":
		return "yaml", h.limits.MaxYAMLBodySize, true
	case "application/toml":
		return "toml", h.limits.MaxTOMLBodySize, true
	default:
		return "", 0, false
	}
}
