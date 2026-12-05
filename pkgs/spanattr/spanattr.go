package spanattr

import (
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/textproto"
	"strconv"
	"strings"
	"unicode/utf8"

	"go.opentelemetry.io/otel/attribute"
)

const (
	// HeaderPrefix starts the name of the span attribute of a request header.
	HeaderPrefix = "http.request.header."
	// MetadataPrefix starts the name of the span attribute of a key of the flag metadata.
	MetadataPrefix = "flagEvaluation.metadata."
	// MaxValueBytes is the longest value of a span attribute that this package sets: a longer one is cut (on a
	// character boundary). The SDK has no limit unless the operator sets OTEL_ATTRIBUTE_VALUE_LENGTH_LIMIT.
	MaxValueBytes = 256
	// MaxHeaderValues is the most values of one header that the span of a request gets.
	MaxHeaderValues = 8
)

// The errors of the lists, matched with [errors.Is].
var (
	// ErrRefusedHeader is the error of a header that carries a credential.
	ErrRefusedHeader = errors.New("header is refused, it carries credentials")
	// ErrInvalidHeader is the error of a header name that is empty, a wildcard or not an HTTP token.
	ErrInvalidHeader = errors.New("not a header name")
	// ErrInvalidKey is the error of an empty metadata key.
	ErrInvalidKey = errors.New("empty metadata key")
)

// isCredentialHeader reports whether the lower case name is a header that never goes on a span: the credentials of
// the HTTP protocol, and the headers that the relay reads its API keys and admin keys from (the X-API-Key header and
// the bearer token of the Authorization header).
func isCredentialHeader(lower string) bool {
	switch lower {
	case "authorization", "proxy-authorization", "cookie", "set-cookie", "x-api-key":
		return true
	default:
		return false
	}
}

// AttributeLists are the entries that an operator chose.
type AttributeLists struct {
	// RequestHeaders are the names of request headers: each goes on the span as http.request.header.<lowercase name>
	// with the values of the header.
	RequestHeaders []string `json:"requestHeaders,omitempty" yaml:"requestHeaders,omitempty"`
	// FlagMetadata are keys of the metadata of the evaluated flag: each goes on the span as
	// flagEvaluation.metadata.<key> when its value is a string, boolean or number.
	FlagMetadata []string `json:"flagMetadata,omitempty" yaml:"flagMetadata,omitempty"`
}

// CheckHeader tells why a header name can not go on a span: nil when it can.
func CheckHeader(name string) error {
	switch {
	case name == "":
		return fmt.Errorf("%w: empty", ErrInvalidHeader)
	case strings.Contains(name, "*"):
		return fmt.Errorf("%w: wildcards are not allowed", ErrInvalidHeader)
	case !isToken(name):
		return fmt.Errorf("%w: it has characters that an HTTP header name can not have", ErrInvalidHeader)
	}

	if isCredentialHeader(strings.ToLower(name)) {
		return ErrRefusedHeader
	}

	return nil
}

// CheckKey tells why a metadata key can not go on a span: nil when it can.
func CheckKey(key string) error {
	if key == "" {
		return ErrInvalidKey
	}

	return nil
}

// isToken reports whether s is made of the characters of an HTTP token (RFC 9110).
func isToken(s string) bool {
	for i := range len(s) {
		c := s[i]

		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case strings.IndexByte("!#$%&'*+-.^_`|~", c) >= 0:
		default:
			return false
		}
	}

	return true
}

// Check returns the problems of the lists, each naming its entry, nil when there is none.
func (l *AttributeLists) Check() error {
	if l == nil {
		return nil
	}

	var errs []error

	for i, name := range l.RequestHeaders {
		err := CheckHeader(name)
		if err != nil {
			errs = append(errs, fmt.Errorf("requestHeaders[%d] %q: %w", i, name, err))
		}
	}

	for i, key := range l.FlagMetadata {
		err := CheckKey(key)
		if err != nil {
			errs = append(errs, fmt.Errorf("flagMetadata[%d] %q: %w", i, key, err))
		}
	}

	return errors.Join(errs...)
}

// IsEmpty reports whether the lists name nothing.
func (l *AttributeLists) IsEmpty() bool {
	return l == nil || len(l.RequestHeaders) == 0 && len(l.FlagMetadata) == 0
}

// Span is what this package needs of a span.
type Span interface {
	SetAttributes(kv ...attribute.KeyValue)
}

type header struct {
	// canonical is the key of the header in a [http.Header].
	canonical string
	attr      attribute.Key
}

type metaKey struct {
	key  string
	attr attribute.Key
}

// Set is the resolved lists: what the request path looks up. It is built once and never changed.
type Set struct {
	headers []header
	keys    []metaKey
}

// Resolve merges the lists of the bootstrap and the ones of a flag (either may be nil): the entries of both, the
// duplicates once. An entry that [AttributeLists.Check] refuses is left out. It returns nil when nothing is left, so
// the request path takes one branch.
func Resolve(base, extra *AttributeLists) *Set {
	if base.IsEmpty() && extra.IsEmpty() {
		return nil
	}

	set := &Set{}
	seenHeader := map[string]struct{}{}
	seenKey := map[string]struct{}{}

	for _, lists := range []*AttributeLists{base, extra} {
		if lists == nil {
			continue
		}

		for _, name := range lists.RequestHeaders {
			lower := strings.ToLower(name)
			if _, dup := seenHeader[lower]; dup || CheckHeader(name) != nil {
				continue
			}

			seenHeader[lower] = struct{}{}
			set.headers = append(set.headers, header{
				canonical: textproto.CanonicalMIMEHeaderKey(name), attr: attribute.Key(HeaderPrefix + lower),
			})
		}

		for _, key := range lists.FlagMetadata {
			if _, dup := seenKey[key]; dup || CheckKey(key) != nil {
				continue
			}

			seenKey[key] = struct{}{}
			set.keys = append(set.keys, metaKey{key: key, attr: attribute.Key(MetadataPrefix + key)})
		}
	}

	if len(set.headers) == 0 && len(set.keys) == 0 {
		return nil
	}

	return set
}

// Record puts the chosen request headers and flag metadata keys on the span: what is absent adds nothing. A nil set
// does nothing.
func (s *Set) Record(span Span, headers http.Header, metadata map[string]any) {
	if s == nil {
		return
	}

	attrs := make([]attribute.KeyValue, 0, len(s.headers)+len(s.keys))
	attrs = s.appendHeaders(attrs, headers)

	for i := range s.keys {
		if value, ok := metadata[s.keys[i].key]; ok {
			if kv, scalar := scalarAttribute(s.keys[i].attr, value); scalar {
				attrs = append(attrs, kv)
			}
		}
	}

	if len(attrs) > 0 {
		span.SetAttributes(attrs...)
	}
}

// RecordHeaders puts the chosen request headers on the span (the span of a request that answers many flags). A nil set
// does nothing.
func (s *Set) RecordHeaders(span Span, headers http.Header) {
	if s == nil {
		return
	}

	attrs := s.appendHeaders(make([]attribute.KeyValue, 0, len(s.headers)), headers)
	if len(attrs) > 0 {
		span.SetAttributes(attrs...)
	}
}

func (s *Set) appendHeaders(attrs []attribute.KeyValue, headers http.Header) []attribute.KeyValue {
	for i := range s.headers {
		values := headers[s.headers[i].canonical]
		if len(values) == 0 {
			continue
		}

		values = values[:min(len(values), MaxHeaderValues)]
		capped := make([]string, len(values))

		for j, value := range values {
			capped[j] = capValue(value)
		}

		attrs = append(attrs, attribute.StringSlice(string(s.headers[i].attr), capped))
	}

	return attrs
}

// capValue cuts a value at [MaxValueBytes] on a character boundary and makes it valid UTF-8.
func capValue(value string) string {
	if len(value) > MaxValueBytes {
		end := MaxValueBytes
		for end > 0 && !utf8.RuneStart(value[end]) {
			end--
		}

		value = value[:end]
	}

	if !utf8.ValidString(value) {
		value = strings.ToValidUTF8(value, "�")
	}

	return value
}

// scalarAttribute makes the attribute of a metadata value that is a string, a boolean or a number that fits; any other
// kind has none.
func scalarAttribute(key attribute.Key, value any) (attribute.KeyValue, bool) {
	switch typed := value.(type) {
	case string:
		return key.String(capValue(typed)), true
	case bool:
		return key.Bool(typed), true
	case float32:
		return floatAttribute(key, float64(typed))
	case float64:
		return floatAttribute(key, typed)
	default:
		return integerAttribute(key, value)
	}
}

// integerAttribute makes the attribute of an integer of any width; any other kind has none.
func integerAttribute(key attribute.Key, value any) (attribute.KeyValue, bool) {
	switch typed := value.(type) {
	case int:
		return key.Int(typed), true
	case int8:
		return key.Int64(int64(typed)), true
	case int16:
		return key.Int64(int64(typed)), true
	case int32:
		return key.Int64(int64(typed)), true
	case int64:
		return key.Int64(typed), true
	case uint8:
		return key.Int64(int64(typed)), true
	case uint16:
		return key.Int64(int64(typed)), true
	case uint32:
		return key.Int64(int64(typed)), true
	case uint:
		return unsignedAttribute(key, uint64(typed))
	case uint64:
		return unsignedAttribute(key, typed)
	default:
		return attribute.KeyValue{}, false
	}
}

func unsignedAttribute(key attribute.Key, v uint64) (attribute.KeyValue, bool) {
	if v > math.MaxInt64 {
		return key.String(strconv.FormatUint(v, 10)), true
	}

	return key.Int64(int64(v)), true
}

func floatAttribute(key attribute.Key, v float64) (attribute.KeyValue, bool) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return attribute.KeyValue{}, false
	}

	return key.Float64(v), true
}
