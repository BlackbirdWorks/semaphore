package s3publish

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/blackbirdworks/semaphore/controlplane/manifestsig"
)

// signatureAttempts is how many times ensureSignature re-reads the signature document after a lost conditional
// write before it gives up with ErrConflict.
const signatureAttempts = 3

var errDocumentTooLarge = errors.New("the new signatures do not fit in a signature document")

// ensureSignature makes sure that the signature document of the manifest bytes at key (key + ".sig") holds a
// signature of body by the configured signer, and does nothing without one. Call it only with bytes the publisher
// produced in this run (the manifest it is about to write, or the history copy of one it just wrote): it signs
// whatever it is given. The document keeps the signatures of the last manifests, so the write that comes before the
// manifest never leaves a reader that still holds the old manifest without a signature of it. The write is
// conditional (create-only, or on the ETag read), so a second publisher cannot drop an entry that was just added.
//
// live is the digest of the manifest that is live at key when the signature comes before the manifest write (empty
// otherwise): its entries are never evicted, so a write that fails after the signature leaves the live manifest
// verifiable.
func (p *Publisher) ensureSignature(ctx context.Context, key string, body []byte, live string) error {
	signer := p.cfg.Signer
	if signer == nil {
		return nil
	}

	return p.putSignatures(ctx, manifestsig.KeyFor(key), []manifestsig.Signature{signer.Sign(body)}, live)
}

// carrySignature copies the signatures that the document of the manifest at fromKey holds for body to the document
// of toKey, and reports whether it copied any. It signs nothing, so it needs no trust in body: a copy carries exactly
// what the live manifest had, whoever made it, and a reader verifies it as it verifies any signature. An entry of
// the signer's own key id that does not verify is not copied; every other entry is opaque data. The document of
// fromKey may be missing, unreadable or hold other manifests: nothing is copied then.
func (p *Publisher) carrySignature(ctx context.Context, fromKey, toKey string, body []byte) (bool, error) {
	signer := p.cfg.Signer
	if signer == nil {
		return false, nil
	}

	sigKey := manifestsig.KeyFor(fromKey)

	data, _, err := p.read(ctx, sigKey, "", manifestsig.MaxDocumentBytes)

	switch {
	case isNotFound(err), errors.Is(err, errTooLarge):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("%w: %w", ErrSignature, err)
	}

	held := manifestsig.ParseLenient(data)
	if held == nil {
		return false, nil
	}

	own := signer.Public()

	var entries []manifestsig.Signature

	for _, entry := range held.ForDigest(manifestsig.DigestOf(body)) {
		if entry.KeyID == own.ID && !own.Verifies(body, &entry) {
			continue
		}

		entries = append(entries, entry)
	}

	if len(entries) == 0 {
		return false, nil
	}

	return true, p.putSignatures(ctx, manifestsig.KeyFor(toKey), entries, "")
}

// putSignatures adds the entries to the signature document at sigKey, re-reading it after a lost conditional write.
func (p *Publisher) putSignatures(
	ctx context.Context, sigKey string, entries []manifestsig.Signature, live string,
) error {
	for range signatureAttempts {
		done, err := p.mergeSignatures(ctx, sigKey, entries, live)
		if err != nil {
			return err
		}

		if done {
			return nil
		}
	}

	return fmt.Errorf("%w: %s", ErrConflict, sigKey)
}

// mergeSignatures is one read and conditional write of the signature document. It reports false when the write lost.
// The write is skipped only when the document is well formed and holds every entry exactly (an ed25519 signature is
// deterministic, so an equal entry is a valid one): an entry with the same digest and key id and other signature
// bytes is replaced. A document that a reader would reject is rewritten from its well-formed entries, so stored
// garbage costs only itself; an entry never evicts one of the new ones, which come last.
func (p *Publisher) mergeSignatures(
	ctx context.Context, sigKey string, entries []manifestsig.Signature, live string,
) (bool, error) {
	data, etag, err := p.read(ctx, sigKey, "", manifestsig.MaxDocumentBytes)
	doc := &manifestsig.Document{}
	input := &s3.PutObjectInput{
		Bucket: aws.String(p.cfg.Bucket), Key: aws.String(sigKey), ContentType: aws.String("application/json"),
	}

	switch {
	case isNotFound(err):
		input.IfNoneMatch = aws.String(anyETag)
	case errors.Is(err, errTooLarge):
		input.IfMatch = aws.String(etag)
	case err != nil:
		return false, fmt.Errorf("%w: %w", ErrSignature, err)
	default:
		input.IfMatch = aws.String(etag)

		var clean bool

		doc, clean = heldDocument(data)
		if clean && holdsAll(doc, entries) {
			return true, nil
		}
	}

	out, err := addWithin(doc, entries, live)
	if err != nil {
		return false, fmt.Errorf("%w: %w", ErrSignature, err)
	}

	input.Body = bytes.NewReader(out)

	_, err = p.api.PutObject(ctx, input)

	switch {
	case err == nil:
		return true, nil
	case isPrecondition(err) || (input.IfMatch != nil && isNotFound(err)):
		return false, nil
	}

	return false, fmt.Errorf("%w: %w", ErrSignature, &OperationError{Operation: opPut, Key: sigKey, Err: err})
}

// addWithin adds the entries to the document and encodes it so that a reader accepts it: at most
// [manifestsig.MaxSignatures] entries and [manifestsig.MaxDocumentBytes] bytes, a reader rejects a larger document
// whole. Entries go oldest first, but never the new entries and never those of the live digest (the manifest that
// stays live if the manifest write after this fails). It fails when what must stay does not fit.
func addWithin(doc *manifestsig.Document, entries []manifestsig.Signature, live string) ([]byte, error) {
	var kept []manifestsig.Signature

	if live != "" {
		kept = slices.DeleteFunc(slices.Clone(doc.Signatures), func(held manifestsig.Signature) bool {
			return held.ManifestSHA256 != live
		})
	}

	for i := range entries {
		doc.Add(entries[i])
	}

	// Add keeps the newest entries: put back the live ones it dropped, before everything else.
	missing := slices.DeleteFunc(kept, func(held manifestsig.Signature) bool {
		return slices.Contains(doc.Signatures, held) ||
			slices.ContainsFunc(entries, func(e manifestsig.Signature) bool {
				return e.ManifestSHA256 == held.ManifestSHA256 && e.KeyID == held.KeyID
			})
	})
	doc.Signatures = append(missing, doc.Signatures...)

	for {
		out, err := doc.Marshal()
		if err != nil {
			return nil, fmt.Errorf("encode: %w", err)
		}

		if len(out) <= manifestsig.MaxDocumentBytes && len(doc.Signatures) <= manifestsig.MaxSignatures {
			return out, nil
		}

		drop := slices.IndexFunc(doc.Signatures, func(held manifestsig.Signature) bool {
			return held.ManifestSHA256 != live && !slices.Contains(entries, held)
		})
		if drop < 0 {
			return nil, fmt.Errorf("%w: %d bytes, the limit is %d", errDocumentTooLarge, len(out),
				manifestsig.MaxDocumentBytes)
		}

		doc.Signatures = slices.Delete(slices.Clone(doc.Signatures), drop, drop+1)
	}
}

// heldDocument returns the document stored, and whether a reader accepts it as it is. A document that a reader
// rejects is salvaged: the result holds its well-formed entries, and is empty when nothing can be read.
func heldDocument(data []byte) (*manifestsig.Document, bool) {
	doc, err := manifestsig.Parse(data)
	if err == nil {
		return doc, true
	}

	doc = manifestsig.ParseLenient(data)
	if doc == nil {
		doc = &manifestsig.Document{}
	}

	return doc, false
}

// holdsAll reports whether the document holds every entry exactly.
func holdsAll(doc *manifestsig.Document, entries []manifestsig.Signature) bool {
	for i := range entries {
		if !slices.Contains(doc.Signatures, entries[i]) {
			return false
		}
	}

	return true
}

// requireSigned checks, when a signer is configured, that the manifest bytes at key (a history copy, or the live
// manifest of a source channel) carry a valid signature by a key the publisher trusts: its own and Config.TrustedKeys.
// Rollback and Promote write a new manifest from what such a manifest lists and sign it, so signing it would turn a
// manifest that someone else put there into a signed one. Without a signer nothing is signed and nothing is checked.
// With allow the failure is turned into a warning in res (the operator inspected the content); a store failure never
// is.
func (p *Publisher) requireSigned(ctx context.Context, key string, body []byte, allow bool, res *Result) error {
	signer := p.cfg.Signer
	if signer == nil {
		return nil
	}

	data, _, err := p.read(ctx, manifestsig.KeyFor(key), "", manifestsig.MaxDocumentBytes)

	switch {
	case isNotFound(err):
		data = nil
	case errors.Is(err, errTooLarge):
		data = []byte{0}
	case err != nil:
		return fmt.Errorf("%w: %w", ErrSignature, err)
	}

	verifier, err := manifestsig.NewVerifier(append([]manifestsig.PublicKey{signer.Public()}, p.cfg.TrustedKeys...)...)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrConfig, err)
	}

	err = verifier.Verify(body, data)
	if err == nil {
		return nil
	}

	if !allow {
		return fmt.Errorf("%w: %s: %w (to restore content that was inspected, allow signing unverified content; "+
			"to restore content signed by an older key, trust that key)", ErrUnverified, key, err)
	}

	res.Warnings = append(res.Warnings, fmt.Sprintf(
		"signing content that was not verified: %s has no valid signature by a trusted key (%v)", key, err))

	return nil
}
