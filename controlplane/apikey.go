package controlplane

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"gopkg.in/yaml.v3"
)

// Limits of an API key entry.
const (
	// MaxKeyIDLength is the longest id of an API key entry, in bytes.
	MaxKeyIDLength = 64
	// DigestHexLength is the length of the hexadecimal text of a SHA-256 digest.
	DigestHexLength = 2 * sha256.Size
)

// keyIDRule is the rule of the id of an API key entry: a letter or digit, then letters, digits, dot, dash and
// underscore. The id is printed in logs and problems, so it has no space and no control character.
var keyIDRule = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

// APIKey is one entry of the apiKeys list of a flag set. It is written in one of two forms:
//   - a plain string: the key itself, whatever its text. This form has no id and no expiry;
//   - a mapping {id, sha256, expires}: the document holds the SHA-256 digest of the key, in hexadecimal, and
//     never the key. expires is optional (RFC 3339): from that instant the entry is not accepted anymore.
//
// Both forms can be mixed in one list. A plain key is a secret: never log it.
type APIKey struct {
	// Expires is the instant from which the entry is rejected. Optional. It is written last in a document.
	Expires *time.Time `json:"expires,omitempty" yaml:"expires,omitempty"`
	// Plain is the key of the plain form. It is empty for an entry.
	Plain string `json:"-" yaml:"-"`
	// ID names the entry in logs and problems. Required for an entry.
	ID string `json:"id" yaml:"id"`
	// SHA256 is the hexadecimal SHA-256 digest of the key (64 digits, any case). Required for an entry.
	SHA256 string `json:"sha256" yaml:"sha256"`
}

// PlainKeys returns the plain-form entries of the keys.
func PlainKeys(keys ...string) []APIKey {
	if keys == nil {
		return nil
	}

	out := make([]APIKey, len(keys))
	for i, key := range keys {
		out[i] = APIKey{Plain: key}
	}

	return out
}

// Hashed reports whether the entry is written in the mapping form: it has an id, a digest or an expiry.
func (k APIKey) Hashed() bool {
	return k.ID != "" || k.SHA256 != "" || k.Expires != nil
}

// HashKey returns the SHA-256 digest of an API key. API keys are random tokens of high entropy, so a plain
// digest is the contract of the entry form.
func HashKey(key string) [sha256.Size]byte {
	return sha256.Sum256([]byte(key))
}

// HashKeyHex returns the hexadecimal text of [HashKey], in lower case: the value of the sha256 field.
func HashKeyHex(key string) string {
	digest := HashKey(key)

	return hex.EncodeToString(digest[:])
}

// ParseDigest reads the sha256 field of an entry: exactly 64 hexadecimal digits, in any case.
func ParseDigest(text string) ([sha256.Size]byte, bool) {
	var out [sha256.Size]byte

	if len(text) != DigestHexLength {
		return out, false
	}

	_, err := hex.Decode(out[:], []byte(text))

	return out, err == nil
}

// ValidKeyID says whether an id follows the rule of the entry ids (see [MaxKeyIDLength]).
func ValidKeyID(id string) bool { return keyIDRule.MatchString(id) }

// UnmarshalYAML reads either form. The walker of the readers has checked the shape before.
func (k *APIKey) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind == yaml.ScalarNode {
		var plain string

		err := node.Decode(&plain)
		if err != nil {
			return fmt.Errorf("decode API key: %w", err)
		}

		*k = APIKey{Plain: plain}

		return nil
	}

	type entry APIKey // no methods: decodes the mapping form

	var raw entry

	err := node.Decode(&raw)
	if err != nil {
		return fmt.Errorf("decode API key: %w", err)
	}

	*k = APIKey(raw)

	return nil
}

// entryForm is [APIKey] without its methods and without the plain key: the mapping form.
type entryForm APIKey

// MarshalJSON writes the plain form as a JSON string and the entry form as the mapping {id, sha256, expires}.
func (k APIKey) MarshalJSON() ([]byte, error) {
	var (
		out []byte
		err error
	)

	switch {
	case !k.Hashed():
		out, err = json.Marshal(k.Plain)
	case k.Plain != "":
		return nil, ErrAmbiguousKey
	default:
		out, err = json.Marshal(entryForm(k))
	}

	if err != nil {
		return nil, fmt.Errorf("encode API key: %w", err)
	}

	return out, nil
}

// UnmarshalJSON reads either form: a JSON string is a plain key, a JSON object is an entry. An object with a field
// other than id, sha256 and expires is refused.
func (k *APIKey) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)

	if len(trimmed) > 0 && trimmed[0] == '{' {
		var raw entryForm

		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.DisallowUnknownFields()

		err := dec.Decode(&raw)
		if err != nil {
			return fmt.Errorf("decode API key: %w", err)
		}

		*k = APIKey(raw)

		return nil
	}

	var plain string

	err := json.Unmarshal(trimmed, &plain)
	if err != nil {
		return fmt.Errorf("decode API key: %w", err)
	}

	*k = APIKey{Plain: plain}

	return nil
}

// ErrAmbiguousKey is returned when an [APIKey] is written that is both a plain key and an entry.
var ErrAmbiguousKey = errors.New("controlplane: API key is both a plain key and an entry")

// MarshalYAML writes the plain form as a string and the entry form as the mapping {id, sha256, expires}. A key
// that is both is refused: writing one form would drop the other.
func (k APIKey) MarshalYAML() (any, error) {
	if !k.Hashed() {
		return k.Plain, nil
	}

	if k.Plain != "" {
		return nil, ErrAmbiguousKey
	}

	return entryForm(k), nil
}

// String names the key for a log line or an error that formats it with %v or %s: the id of an entry, and never a
// plain key.
func (k APIKey) String() string {
	if k.Hashed() {
		return "APIKey(" + k.ID + ")"
	}

	return "APIKey(plain)"
}

// GoString is [APIKey.String] for %#v.
func (k APIKey) GoString() string { return k.String() }
