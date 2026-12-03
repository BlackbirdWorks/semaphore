package bootstrap

import (
	"encoding/base64"
	jsonv2 "encoding/json/v2"
	"fmt"
	"log/slog"
	"strings"

	"github.com/invopop/jsonschema"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/cmdhelpers/cmdlog"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	keyFromEnv    = "fromEnv"
	keyFromEnvB64 = "fromEnvB64"
	keyFromFile   = "fromFile"
)

// RedactedValue is what every secret prints instead of its content.
const RedactedValue = cmdlog.RedactedValue

type secretKind uint8

const (
	secretUnset secretKind = iota
	secretInline
	secretFromEnv
	secretFromFile
	secretFromEnvB64
)

// Secret is a reference to a sensitive value, written in the file as {fromEnv: NAME}, {fromEnvB64: NAME} (the
// variable holds the value base64-encoded) or {fromFile: PATH}.
// A plain scalar is an inline secret: the validation rejects it unless [LoadOptions.AllowInlineSecrets] is set.
// A Secret never prints its content: every formatting verb and every encoder gives [RedactedValue] for an inline
// value and the reference form for the others.
type Secret struct {
	value string
	kind  secretKind
}

// IsSet reports whether the secret has a value or a reference.
func (s Secret) IsSet() bool { return s.kind != secretUnset }

// IsZero reports whether the secret is unset, so that encoders omit it.
func (s Secret) IsZero() bool { return s.kind == secretUnset }

// IsInline reports whether the secret is a plain value written in the file.
func (s Secret) IsInline() bool { return s.kind == secretInline }

// UnmarshalYAML implements [yaml.Unmarshaler].
func (s *Secret) UnmarshalYAML(node *yaml.Node) error {
	switch node.Kind {
	case yaml.ScalarNode:
		if node.Tag == nullTag {
			return nil
		}

		if node.Tag != tagStr {
			return fmt.Errorf("%w: write it as a string", ErrInvalidSecret)
		}

		*s = Secret{kind: secretInline, value: node.Value}

		return nil
	case yaml.MappingNode:
		ref, err := parseSecretRef(node)
		if err != nil {
			return err
		}

		*s = ref

		return nil
	case yaml.DocumentNode, yaml.SequenceNode, yaml.AliasNode:
	}

	return fmt.Errorf("%w: expected a mapping with fromEnv, fromEnvB64 or fromFile", ErrInvalidSecret)
}

// pairWidth is the number of nodes of one key and its value in a mapping.
const pairWidth = 2

// parseSecretRef reads the mapping form. A mapping with several forms is refused and names the keys.
func parseSecretRef(node *yaml.Node) (Secret, error) {
	if len(node.Content) > pairWidth {
		keys := make([]string, 0, len(node.Content)/pairWidth)
		for i := 0; i < len(node.Content); i += pairWidth {
			keys = append(keys, node.Content[i].Value)
		}

		return Secret{}, fmt.Errorf("%w: expected exactly one of fromEnv, fromEnvB64 or fromFile, got %s",
			ErrInvalidSecret, strings.Join(keys, ", "))
	}

	if len(node.Content) != pairWidth || node.Content[1].Kind != yaml.ScalarNode ||
		node.Content[1].Tag != tagStr || node.Content[1].Value == "" {
		return Secret{}, fmt.Errorf(
			"%w: expected exactly one of fromEnv, fromEnvB64 or fromFile with a non-empty value",
			ErrInvalidSecret,
		)
	}

	value := node.Content[1].Value

	switch node.Content[0].Value {
	case keyFromEnv:
		return Secret{kind: secretFromEnv, value: value}, nil
	case keyFromEnvB64:
		return Secret{kind: secretFromEnvB64, value: value}, nil
	case keyFromFile:
		return Secret{kind: secretFromFile, value: value}, nil
	}

	return Secret{}, fmt.Errorf("%w: expected exactly one of fromEnv, fromEnvB64 or fromFile", ErrInvalidSecret)
}

// MarshalYAML implements [yaml.Marshaler]: the reference form, or the marker for an inline value.
func (s Secret) MarshalYAML() (any, error) { //nolint:unparam // yaml.Marshaler signature
	return s.ref(), nil
}

// MarshalJSON implements [json.Marshaler]: the reference form, or the marker for an inline value.
func (s Secret) MarshalJSON() ([]byte, error) {
	out, err := jsonv2.Marshal(s.ref(), jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("marshal secret: %w", err)
	}

	return out, nil
}

// MarshalText implements [encoding.TextMarshaler].
func (Secret) MarshalText() ([]byte, error) { //nolint:unparam // encoding.TextMarshaler signature
	return []byte(RedactedValue), nil
}

// String implements [fmt.Stringer].
func (Secret) String() string { return RedactedValue }

// GoString implements [fmt.GoStringer].
func (Secret) GoString() string { return RedactedValue }

// Format implements [fmt.Formatter] so that no verb prints the content.
func (Secret) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte(RedactedValue)) }

// LogValue implements [slog.LogValuer].
func (Secret) LogValue() slog.Value { return slog.StringValue(RedactedValue) }

// JSONSchema describes the reference form of a secret.
func (Secret) JSONSchema() *jsonschema.Schema { return secretSchema(false) }

// AdminKey is an entry of auth.adminKeys: a plain string (API keys are UUIDs set dynamically, not secrets in the
// sense of connection credentials) or a secret reference. It is redacted everywhere like a [Secret].
type AdminKey struct {
	Secret
}

// JSONSchema describes a plain string or a reference.
func (AdminKey) JSONSchema() *jsonschema.Schema { return secretSchema(true) }

func secretSchema(allowScalar bool) *jsonschema.Schema {
	props := jsonschema.NewProperties()
	props.Set("fromEnv", &jsonschema.Schema{Type: jsonString, MinLength: new(uint64(1))})
	props.Set("fromEnvB64", &jsonschema.Schema{Type: jsonString, MinLength: new(uint64(1))})
	props.Set("fromFile", &jsonschema.Schema{Type: jsonString, MinLength: new(uint64(1))})

	ref := &jsonschema.Schema{
		Type:                 "object",
		Properties:           props,
		AdditionalProperties: jsonschema.FalseSchema,
		MinProperties:        new(uint64(1)),
		MaxProperties:        new(uint64(1)),
	}
	if !allowScalar {
		return ref
	}

	return &jsonschema.Schema{OneOf: []*jsonschema.Schema{{Type: jsonString, MinLength: new(uint64(1))}, ref}}
}

// ResolvedSecret is the value of a [Secret] once read from the environment or a file. It prints the marker with
// every verb and encoder: the content is only reachable through [ResolvedSecret.Reveal].
type ResolvedSecret struct {
	value string
}

// Reveal returns the content. Pass it to the client that needs it and never log it.
func (r ResolvedSecret) Reveal() string { return r.value }

// String implements [fmt.Stringer].
func (ResolvedSecret) String() string { return RedactedValue }

// GoString implements [fmt.GoStringer].
func (ResolvedSecret) GoString() string { return RedactedValue }

// Format implements [fmt.Formatter] so that no verb prints the content.
func (ResolvedSecret) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte(RedactedValue)) }

// MarshalText implements [encoding.TextMarshaler].
func (ResolvedSecret) MarshalText() ([]byte, error) { //nolint:unparam // encoding.TextMarshaler signature
	return []byte(RedactedValue), nil
}

// MarshalJSON implements [json.Marshaler].
func (ResolvedSecret) MarshalJSON() ([]byte, error) {
	out, err := jsonv2.Marshal(RedactedValue, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("marshal secret: %w", err)
	}

	return out, nil
}

// MarshalYAML implements [yaml.Marshaler].
func (ResolvedSecret) MarshalYAML() (any, error) { return RedactedValue, nil }

// LogValue implements [slog.LogValuer].
func (ResolvedSecret) LogValue() slog.Value { return slog.StringValue(RedactedValue) }

// EnvName is the name of the environment variable of a fromEnv or fromEnvB64 reference, and false for any other
// secret.
func (s Secret) EnvName() (string, bool) {
	return s.value, s.kind == secretFromEnv || s.kind == secretFromEnvB64
}

// Resolve reads the value of the secret through the injected environment and file readers.
func (s Secret) Resolve(opts LoadOptions) (ResolvedSecret, error) {
	switch s.kind {
	case secretInline:
		return ResolvedSecret{value: s.value}, nil
	case secretFromEnv:
		if opts.LookupEnv != nil {
			if v, ok := opts.LookupEnv(s.value); ok {
				return ResolvedSecret{value: v}, nil
			}
		}

		return ResolvedSecret{}, fmt.Errorf("%w: environment variable %s is not set", ErrSecretUnresolved, s.value)
	case secretFromEnvB64:
		return s.resolveB64(opts)
	case secretFromFile:
		if opts.ReadFile == nil {
			return ResolvedSecret{}, fmt.Errorf("%w: %w", ErrSecretUnresolved, ErrNoReader)
		}

		b, err := opts.ReadFile(s.value)
		if err != nil {
			return ResolvedSecret{}, fmt.Errorf("%w: file %s: %w", ErrSecretUnresolved, s.value, err)
		}

		return ResolvedSecret{value: strings.TrimRight(string(b), "\r\n")}, nil
	case secretUnset:
	}

	return ResolvedSecret{}, fmt.Errorf("%w: not set", ErrSecretUnresolved)
}

// resolveB64 reads the variable and decodes it. A value that does not decode is an error that names the variable and
// carries nothing of the value, not even what the decoder says about it.
func (s Secret) resolveB64(opts LoadOptions) (ResolvedSecret, error) {
	if opts.LookupEnv != nil {
		if v, ok := opts.LookupEnv(s.value); ok {
			decoded, err := decodeBase64(v)
			if err != nil {
				return ResolvedSecret{}, fmt.Errorf("%w: environment variable %s is not valid base64",
					ErrSecretUnresolved, s.value)
			}

			return ResolvedSecret{value: decoded}, nil
		}
	}

	return ResolvedSecret{}, fmt.Errorf("%w: environment variable %s is not set", ErrSecretUnresolved, s.value)
}

const (
	// quantum is the length of a group of base64 characters.
	quantum = 4
	// maxPadding is the most "=" that a group carries.
	maxPadding = 2
)

// decodeBase64 accepts the standard and the URL-safe alphabet, with or without padding, and ignores white space
// anywhere (a value wrapped by base64 without -w0 has line breaks). Trailing CR and LF of the decoded value are
// removed, as for fromFile. The error is deliberately opaque.
func decodeBase64(text string) (string, error) {
	clean := strings.Map(func(r rune) rune {
		switch r {
		case ' ', '\t', '\r', '\n':
			return -1
		}

		return r
	}, text)

	body, ok := stripPadding(clean)
	if !ok {
		return "", ErrSecretUnresolved
	}

	clean = body

	b, err := base64.RawStdEncoding.DecodeString(clean)
	if err != nil {
		b, err = base64.RawURLEncoding.DecodeString(clean)
	}

	if err != nil {
		return "", ErrSecretUnresolved
	}

	// Same rule as fromFile: a trailing line break is not part of a key or token ("base64 < file" of a one-line file
	// ends in one). For a PEM it is harmless.
	return strings.TrimRight(string(b), "\r\n"), nil
}

// stripPadding removes the padding of a value. No padding is accepted; with padding the value must be a whole number
// of 4-character groups with exactly the padding that its last group needs (one or two "="), and "=" may not appear
// elsewhere. A value of only padding is refused. An empty value stays empty.
func stripPadding(text string) (string, bool) {
	body := strings.TrimRight(text, "=")
	pad := len(text) - len(body)

	switch {
	case pad == 0:
		return body, true
	case body == "" || pad > maxPadding || len(text)%quantum != 0 || len(body)%quantum != quantum-pad:
		return "", false
	}

	return body, true
}

// ref gives the printable form: the reference for fromEnv, fromEnvB64 and fromFile, the marker otherwise.
func (s Secret) ref() any {
	switch s.kind {
	case secretFromEnv:
		return map[string]string{keyFromEnv: s.value}
	case secretFromEnvB64:
		return map[string]string{keyFromEnvB64: s.value}
	case secretFromFile:
		return map[string]string{keyFromFile: s.value}
	case secretUnset, secretInline:
	}

	return RedactedValue
}

// key is the name of the reference form in the file.
func (s Secret) key() string {
	switch s.kind {
	case secretFromEnvB64:
		return keyFromEnvB64
	case secretFromFile:
		return keyFromFile
	case secretUnset, secretInline, secretFromEnv:
	}

	return keyFromEnv
}
