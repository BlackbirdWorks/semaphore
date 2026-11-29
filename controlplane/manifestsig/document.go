package manifestsig

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// Format limits and names.
const (
	// DocumentVersion is the version of the signature document.
	DocumentVersion = 1
	// AlgorithmEd25519 is the only algorithm that is verified today.
	AlgorithmEd25519 = "ed25519"
	// KeySuffix is appended to the key of a manifest to get the key of its signature document.
	KeySuffix = ".sig"
	// MaxDocumentBytes bounds a signature document: a reader never buffers more.
	MaxDocumentBytes = 64 << 10
	// MaxSignatures is the number of signatures a document keeps; the oldest are dropped first.
	MaxSignatures = 8
	// MaxKeyIDBytes bounds a key id.
	MaxKeyIDBytes = 64
	// maxSalvagedAlgorithmBytes and maxSalvagedSignatureBytes bound the fields of an entry that [ParseLenient] keeps:
	// a longer one is garbage that a writer does not carry forward. [Parse] does not apply them.
	maxSalvagedAlgorithmBytes = 32
	maxSalvagedSignatureBytes = 1024

	ed25519SignatureBytes = 64
)

// Sentinel errors of verification. The reader maps each to a closed rejection reason; none carries key material.
var (
	// ErrMissing: the signature document does not exist or is empty.
	ErrMissing = errors.New("manifestsig: no signature document")
	// ErrMalformed: the signature document cannot be decoded or breaks the format.
	ErrMalformed = errors.New("manifestsig: malformed signature document")
	// ErrMismatch: no signature in the document is for these manifest bytes.
	ErrMismatch = errors.New("manifestsig: no signature for these manifest bytes")
	// ErrUnknownKey: every signature for these bytes names a key id that is not trusted (or an unknown algorithm).
	ErrUnknownKey = errors.New("manifestsig: signature by an untrusted key")
	// ErrInvalid: a trusted key signed these bytes according to the document, but the signature does not verify.
	ErrInvalid = errors.New("manifestsig: signature does not verify")
	// ErrInvalidKeyID: a key id is empty, too long or has characters outside [A-Za-z0-9._-].
	ErrInvalidKeyID = errors.New("manifestsig: invalid key id")
)

var keyIDPattern = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)

// KeyFor returns the key of the signature document of the manifest at manifestKey.
func KeyFor(manifestKey string) string { return manifestKey + KeySuffix }

// CheckKeyID reports whether id is a usable key id.
func CheckKeyID(id string) error {
	if id == "" || len(id) > MaxKeyIDBytes || !keyIDPattern.MatchString(id) {
		return ErrInvalidKeyID
	}

	return nil
}

// Signature is one signature of one manifest.
type Signature struct {
	// Algorithm is [AlgorithmEd25519].
	Algorithm string `json:"algorithm"`
	// KeyID names the key that signed, as the reader's trusted keys do.
	KeyID string `json:"keyId"`
	// ManifestSHA256 is the hex SHA-256 of the signed manifest bytes.
	ManifestSHA256 string `json:"manifestSha256"`
	// Signature is the base64 (standard, padded) signature over the manifest bytes.
	Signature string `json:"signature"`
}

// Document is the content of a signature object.
type Document struct {
	// Signatures are in the order they were added, the newest last.
	Signatures []Signature `json:"signatures"`
	// Version is [DocumentVersion].
	Version int `json:"version"`
}

// DigestOf returns the hex SHA-256 of the manifest bytes.
func DigestOf(manifest []byte) string {
	sum := sha256.Sum256(manifest)

	return hex.EncodeToString(sum[:])
}

// Parse decodes and checks a signature document.
func Parse(data []byte) (*Document, error) {
	if len(data) == 0 {
		return nil, ErrMissing
	}

	if len(data) > MaxDocumentBytes {
		return nil, fmt.Errorf("%w: over %d bytes", ErrMalformed, MaxDocumentBytes)
	}

	var doc Document

	err := json.Unmarshal(data, &doc)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrMalformed, err)
	}

	if doc.Version != DocumentVersion {
		return nil, fmt.Errorf("%w: unsupported version %d", ErrMalformed, doc.Version)
	}

	if len(doc.Signatures) == 0 || len(doc.Signatures) > MaxSignatures {
		return nil, fmt.Errorf("%w: expected 1 to %d signatures", ErrMalformed, MaxSignatures)
	}

	for i := range doc.Signatures {
		err = doc.Signatures[i].check()
		if err != nil {
			return nil, fmt.Errorf("%w: signature %d: %w", ErrMalformed, i, err)
		}
	}

	return &doc, nil
}

// ParseLenient decodes a signature document and keeps the entries that are well formed, in their order, whatever
// the rest of the document holds. A writer uses it to merge into a document that a reader would reject as a whole:
// one bad entry then costs only itself. It returns nil when the document cannot be read at all (empty, over
// [MaxDocumentBytes], not JSON, or another version). It checks the format of an entry, never its signature.
func ParseLenient(data []byte) *Document {
	if len(data) == 0 || len(data) > MaxDocumentBytes {
		return nil
	}

	var envelope struct {
		Signatures []json.RawMessage `json:"signatures"`
		Version    int               `json:"version"`
	}

	err := json.Unmarshal(data, &envelope)
	if err != nil || envelope.Version != DocumentVersion {
		return nil
	}

	kept := make([]Signature, 0, len(envelope.Signatures))

	for _, raw := range envelope.Signatures {
		var entry Signature

		if json.Unmarshal(raw, &entry) == nil && entry.check() == nil && entry.withinSalvageBounds() {
			kept = append(kept, entry)
		}
	}

	return &Document{Version: DocumentVersion, Signatures: kept}
}

// ForDigest returns the entries of the document for the manifest digest, in their order.
func (d *Document) ForDigest(digest string) []Signature {
	var out []Signature

	for i := range d.Signatures {
		if d.Signatures[i].ManifestSHA256 == digest {
			out = append(out, d.Signatures[i])
		}
	}

	return out
}

var errEntry = errors.New("bad entry")

func (s *Signature) check() error {
	if s.Algorithm == "" || CheckKeyID(s.KeyID) != nil {
		return fmt.Errorf("%w: algorithm or key id", errEntry)
	}

	digest, err := hex.DecodeString(s.ManifestSHA256)
	if err != nil || len(digest) != sha256.Size || s.ManifestSHA256 != strings.ToLower(s.ManifestSHA256) {
		return fmt.Errorf("%w: digest", errEntry)
	}

	raw, err := base64.StdEncoding.DecodeString(s.Signature)
	if err != nil || (s.Algorithm == AlgorithmEd25519 && len(raw) != ed25519SignatureBytes) {
		return fmt.Errorf("%w: signature", errEntry)
	}

	return nil
}

func (s *Signature) withinSalvageBounds() bool {
	return len(s.Algorithm) <= maxSalvagedAlgorithmBytes && len(s.Signature) <= maxSalvagedSignatureBytes
}

// Marshal encodes the document as indented JSON with a final newline.
func (d *Document) Marshal() ([]byte, error) {
	out, err := json.MarshalIndent(d, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("manifestsig: marshal: %w", err)
	}

	return append(out, '\n'), nil
}

// Has reports whether the document holds a signature of the digest by the key id.
func (d *Document) Has(digest, keyID string) bool {
	for i := range d.Signatures {
		if d.Signatures[i].ManifestSHA256 == digest && d.Signatures[i].KeyID == keyID {
			return true
		}
	}

	return false
}

// Add appends sig as the newest and drops the oldest signatures beyond [MaxSignatures]. An equal digest and key id
// that is already there is replaced, so a document never lists one pair twice.
func (d *Document) Add(sig Signature) {
	kept := d.Signatures[:0:0]

	for i := range d.Signatures {
		if d.Signatures[i].ManifestSHA256 != sig.ManifestSHA256 || d.Signatures[i].KeyID != sig.KeyID {
			kept = append(kept, d.Signatures[i])
		}
	}

	kept = append(kept, sig)
	if len(kept) > MaxSignatures {
		kept = kept[len(kept)-MaxSignatures:]
	}

	d.Version = DocumentVersion
	d.Signatures = kept
}
