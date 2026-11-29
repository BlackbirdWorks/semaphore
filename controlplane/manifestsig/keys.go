package manifestsig

import (
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
)

// Sentinel errors of key handling.
var (
	// ErrKey: key material that cannot be used (not PEM, not ed25519, wrong size). It never names the content.
	ErrKey = errors.New("manifestsig: invalid key")
	// ErrDuplicateKey: two trusted keys share an id.
	ErrDuplicateKey = errors.New("manifestsig: duplicate key id")
)

const (
	pemPrivate = "PRIVATE KEY"
	pemPublic  = "PUBLIC KEY"
	redacted   = "[REDACTED]"
)

// GenerateKey returns a new ed25519 key pair read from random (crypto/rand.Reader in production).
func GenerateKey(random io.Reader) (ed25519.PublicKey, ed25519.PrivateKey, error) {
	pub, priv, err := ed25519.GenerateKey(random)
	if err != nil {
		return nil, nil, fmt.Errorf("manifestsig: generate key: %w", err)
	}

	return pub, priv, nil
}

// EncodePrivateKey returns the PEM (PKCS#8) form of a private key.
func EncodePrivateKey(key ed25519.PrivateKey) ([]byte, error) {
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal private key", ErrKey)
	}

	return pem.EncodeToMemory(&pem.Block{Type: pemPrivate, Bytes: der}), nil
}

// EncodePublicKey returns the PEM (PKIX) form of a public key.
func EncodePublicKey(key ed25519.PublicKey) ([]byte, error) {
	der, err := x509.MarshalPKIXPublicKey(key)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal public key", ErrKey)
	}

	return pem.EncodeToMemory(&pem.Block{Type: pemPublic, Bytes: der}), nil
}

// ParsePublicKey reads a PEM (PKIX) ed25519 public key.
func ParsePublicKey(data []byte) (ed25519.PublicKey, error) {
	block, _ := pem.Decode(data)
	if block == nil || block.Type != pemPublic {
		return nil, fmt.Errorf("%w: expected a PEM %q block", ErrKey, pemPublic)
	}

	parsed, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("%w: not a PKIX public key", ErrKey)
	}

	key, ok := parsed.(ed25519.PublicKey)
	if !ok {
		return nil, fmt.Errorf("%w: not an ed25519 key", ErrKey)
	}

	return key, nil
}

// Signer signs manifests with one private key. It never prints the key: the formatting methods have value receivers,
// so a Signer is redacted by value and by pointer, and the key is captured in a function, so that a struct that holds
// a Signer in an unexported field (which fmt cannot call methods on) prints an address and not the key.
type Signer struct {
	sign func(message []byte) []byte
	id   string
	pub  ed25519.PublicKey
}

// NewSigner returns a signer for the key id and the PEM (PKCS#8) private key.
func NewSigner(id string, privatePEM []byte) (*Signer, error) {
	err := CheckKeyID(id)
	if err != nil {
		return nil, err
	}

	block, _ := pem.Decode(privatePEM)
	if block == nil || block.Type != pemPrivate {
		return nil, fmt.Errorf("%w: expected a PEM %q block", ErrKey, pemPrivate)
	}

	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("%w: not a PKCS#8 private key", ErrKey)
	}

	key, ok := parsed.(ed25519.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("%w: not an ed25519 key", ErrKey)
	}

	pub, _ := key.Public().(ed25519.PublicKey)

	return &Signer{id: id, pub: pub, sign: func(message []byte) []byte { return ed25519.Sign(key, message) }}, nil
}

// ID returns the key id written in every signature.
func (s Signer) ID() string { return s.id }

// Public returns the trusted-key form of the signer: its id and its public key.
func (s Signer) Public() PublicKey {
	return PublicKey{ID: s.id, Key: slices.Clone(s.pub)}
}

// Sign signs the exact manifest bytes.
func (s Signer) Sign(manifest []byte) Signature {
	return Signature{
		Algorithm:      AlgorithmEd25519,
		KeyID:          s.id,
		ManifestSHA256: DigestOf(manifest),
		Signature:      base64.StdEncoding.EncodeToString(s.sign(manifest)),
	}
}

// String implements [fmt.Stringer]: the key is never printed.
func (Signer) String() string { return redacted }

// GoString implements [fmt.GoStringer].
func (Signer) GoString() string { return redacted }

// Format implements [fmt.Formatter] so that no verb prints the key.
func (Signer) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte(redacted)) }

// LogValue implements [slog.LogValuer]: a log record names the signer as redacted.
func (Signer) LogValue() slog.Value { return slog.StringValue(redacted) }

// PublicKey is a trusted key: an id and the key.
type PublicKey struct {
	ID  string
	Key ed25519.PublicKey
}

// Verifies reports whether sig is a valid ed25519 signature of the exact manifest bytes by this key: the key id is the
// one of the key, the digest is the one of the bytes, and the signature verifies.
func (k PublicKey) Verifies(manifest []byte, sig *Signature) bool {
	if sig.KeyID != k.ID || sig.Algorithm != AlgorithmEd25519 || sig.ManifestSHA256 != DigestOf(manifest) ||
		len(k.Key) != ed25519.PublicKeySize {
		return false
	}

	raw, err := base64.StdEncoding.DecodeString(sig.Signature)

	return err == nil && ed25519.Verify(k.Key, manifest, raw)
}

// Verifier checks signature documents against a set of trusted public keys.
type Verifier struct {
	keys map[string]ed25519.PublicKey
}

// NewVerifier returns a verifier that trusts keys. At least one key is required and ids are unique.
func NewVerifier(keys ...PublicKey) (*Verifier, error) {
	if len(keys) == 0 {
		return nil, fmt.Errorf("%w: no trusted key", ErrKey)
	}

	trusted := make(map[string]ed25519.PublicKey, len(keys))

	for i := range keys {
		err := CheckKeyID(keys[i].ID)
		if err != nil {
			return nil, err
		}

		if len(keys[i].Key) != ed25519.PublicKeySize {
			return nil, fmt.Errorf("%w: public key %q has the wrong size", ErrKey, keys[i].ID)
		}

		if _, dup := trusted[keys[i].ID]; dup {
			return nil, fmt.Errorf("%w: %q", ErrDuplicateKey, keys[i].ID)
		}

		trusted[keys[i].ID] = keys[i].Key
	}

	return &Verifier{keys: trusted}, nil
}

// Verify checks that doc, the bytes of a signature object (nil or empty when there is none), holds a signature of the
// exact manifest bytes by a trusted key. The errors are [ErrMissing], [ErrMalformed], [ErrMismatch],
// [ErrUnknownKey] and [ErrInvalid]; they never contain key material.
func (v *Verifier) Verify(manifest, doc []byte) error {
	parsed, err := Parse(doc)
	if err != nil {
		return err
	}

	digest := DigestOf(manifest)
	found, untrusted := false, false

	for i := range parsed.Signatures {
		sig := &parsed.Signatures[i]
		if sig.ManifestSHA256 != digest {
			continue
		}

		key, trusted := v.keys[sig.KeyID]
		if !trusted || sig.Algorithm != AlgorithmEd25519 {
			untrusted = true

			continue
		}

		raw, _ := base64.StdEncoding.DecodeString(sig.Signature)
		if ed25519.Verify(key, manifest, raw) {
			return nil
		}

		found = true
	}

	switch {
	case found:
		return ErrInvalid
	case untrusted:
		return ErrUnknownKey
	}

	return ErrMismatch
}
