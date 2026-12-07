package spanattr

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/textproto"
	"strconv"
	"strings"
	"unicode/utf8"

	"go.opentelemetry.io/otel/attribute"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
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
	// ErrOperatorRefused is the error of a header that the operator refuses with refusedHeaders in the bootstrap.
	ErrOperatorRefused = errors.New("header is refused by the operator (spanAttributes.refusedHeaders)")
	// ErrInvalidHeader is the error of a header name that is empty, a wildcard or not an HTTP token.
	ErrInvalidHeader = errors.New("not a header name")
	// ErrUnknownKey is the error of a key that the lists do not have, in a flag file: a misspelled key would drop a
	// header or a metadata key from the spans without a word.
	ErrUnknownKey = errors.New("unknown key")
	// ErrInvalidKey is the error of an empty metadata key.
	ErrInvalidKey = errors.New("empty metadata key")
)

// isCredentialHeader reports whether the lower case name is a header that never goes on a span: a header whose value
// is a credential (a password, a token, a session, a signed identity). The operator adds more names with
// [NewRefusals]. The names, sorted:
//
//	authorization                   the HTTP credentials, and the bearer token the relay reads its keys from
//	cookie                          session cookies
//	proxy-authorization             the credentials for a proxy
//	set-cookie                      session cookies
//	x-access-token                  an access token
//	x-amz-security-token            a temporary AWS credential
//	x-amzn-oidc-data                the signed identity token of an AWS load balancer
//	x-api-key                       the API key (the relay reads its API keys and admin keys here)
//	x-auth-token                    an authentication token
//	x-csrf-token                    an anti-forgery token
//	x-forwarded-authorization       the credentials that a proxy forwards
//	x-goog-iam-authorization-token  a Google IAM token
//	x-jwt-assertion                 a signed identity token
//	x-original-authorization        the credentials that a proxy forwards
//	x-vault-token                   a Vault token
//	x-xsrf-token                    an anti-forgery token
//
// Headers that carry no credential stay allowed, for example x-forwarded-for, x-request-id and the tenant headers.
func isCredentialHeader(lower string) bool {
	switch lower {
	case "authorization", "cookie", "proxy-authorization", "set-cookie", "x-access-token", "x-amz-security-token",
		"x-amzn-oidc-data", "x-api-key", "x-auth-token", "x-csrf-token", "x-forwarded-authorization",
		"x-goog-iam-authorization-token", "x-jwt-assertion", "x-original-authorization", "x-vault-token",
		"x-xsrf-token":
		return true
	default:
		return false
	}
}

// Refusals are the header names that the operator refuses besides the built-in ones. The zero value and nil refuse
// nothing more. It is read only after it is made.
type Refusals struct {
	names map[string]struct{}
}

// NewRefusals makes the refusals of the names (any case). It returns nil when there is no name.
func NewRefusals(names []string) *Refusals {
	if len(names) == 0 {
		return nil
	}

	refusals := &Refusals{names: make(map[string]struct{}, len(names))}
	for _, name := range names {
		refusals.names[strings.ToLower(name)] = struct{}{}
	}

	return refusals
}

// Has reports whether the operator refuses the header name (any case).
func (r *Refusals) Has(name string) bool {
	if r == nil {
		return false
	}

	_, found := r.names[strings.ToLower(name)]

	return found
}

// CheckHeader is [CheckHeader] with the names that the operator refuses.
func (r *Refusals) CheckHeader(name string) error {
	err := CheckHeader(name)
	if err != nil {
		return err
	}

	if r.Has(name) {
		return ErrOperatorRefused
	}

	return nil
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

// UnmarshalJSONFrom reads the lists of a flag file and refuses a member that is not one of them.
func (l *AttributeLists) UnmarshalJSONFrom(dec *jsontext.Decoder) error {
	type plain AttributeLists

	err := jsonv2.UnmarshalDecode(dec, (*plain)(l), jsonkit.Strict())
	if err != nil {
		return fmt.Errorf("%w", err)
	}

	return nil
}

// UnmarshalYAML reads the lists of a flag file and refuses a key that is not one of them.
func (l *AttributeLists) UnmarshalYAML(node *yaml.Node) error {
	type plain AttributeLists

	if node.Kind == yaml.MappingNode {
		for i := 0; i+1 < len(node.Content); i += 2 {
			switch node.Content[i].Value {
			case "requestHeaders", "flagMetadata", "<<":
			default:
				return fmt.Errorf("line %d: spanAttributes: %w %q", node.Content[i].Line, ErrUnknownKey,
					node.Content[i].Value)
			}
		}
	}

	err := node.Decode((*plain)(l))
	if err != nil {
		return fmt.Errorf("spanAttributes: %w", err)
	}

	return nil
}

// CheckHeader tells why a header name can not go on a span: nil when it can.
func CheckHeader(name string) error {
	err := CheckName(name)
	if err != nil {
		return err
	}

	if isCredentialHeader(strings.ToLower(name)) {
		return ErrRefusedHeader
	}

	return nil
}

// CheckName tells whether a name is a header name (an HTTP token, no wildcard): nil when it is. It does not look at
// the refused names.
func CheckName(name string) error {
	switch {
	case name == "":
		return fmt.Errorf("%w: empty", ErrInvalidHeader)
	case strings.Contains(name, "*"):
		return fmt.Errorf("%w: wildcards are not allowed", ErrInvalidHeader)
	case !isToken(name):
		return fmt.Errorf("%w: it has characters that an HTTP header name can not have", ErrInvalidHeader)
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
func (l *AttributeLists) Check() error { return l.CheckWith(nil) }

// CheckWith is Check with the names that the operator refuses besides the built-in ones.
func (l *AttributeLists) CheckWith(refusals *Refusals) error {
	if l == nil {
		return nil
	}

	var errs []error

	for i, name := range l.RequestHeaders {
		err := refusals.CheckHeader(name)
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
// duplicates once. An entry that [AttributeLists.CheckWith] refuses is left out. It returns nil when nothing is left,
// so the request path takes one branch.
func Resolve(base, extra *AttributeLists, refusals *Refusals) *Set {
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
			if _, dup := seenHeader[lower]; dup || refusals.CheckHeader(name) != nil {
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

// capValue makes a value valid UTF-8 and cuts it at [MaxValueBytes] on a character boundary. The cut comes after the
// repair, which can make the bytes longer, so the result is never longer than the limit.
func capValue(value string) string {
	if !utf8.ValidString(value) {
		value = strings.ToValidUTF8(value, "\uFFFD")
	}

	if len(value) > MaxValueBytes {
		end := MaxValueBytes
		for end > 0 && !utf8.RuneStart(value[end]) {
			end--
		}

		value = value[:end]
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
