package manifestreader

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/blackbirdworks/semaphore/controlplane/manifestsig"
)

// unreadableSignature returns what stands for a signature object that is over [manifestsig.MaxDocumentBytes]: bytes
// that no signature document is made of, so the manifest is rejected as malformed and not as missing.
func unreadableSignature() []byte { return []byte("\x00") }

// loadSignature reads the signature document with a conditional request and keeps it. It reports whether the
// document differs from the one held, and whether a failure came from the request timeout. A missing document is
// not a failure: the verification names it. Every other failure is returned, and the document held stays.
func (r *Reader) loadSignature(ctx context.Context) (bool, bool, error) {
	reqCtx, cancel := r.reqCtx(ctx, r.cfg.RequestTimeout)
	obj, err := r.store.Get(reqCtx, GetRequest{Key: r.sigKey, ETag: r.sigETag, Limit: manifestsig.MaxDocumentBytes})
	timedOut := err != nil && reqCtx.Err() != nil && ctx.Err() == nil

	cancel()

	before := r.sig

	switch {
	case err == nil:
		r.sig, r.sigETag = obj.Bytes, obj.ETag
	case errors.Is(err, ErrNotModified):
		return false, false, nil
	case errors.Is(err, ErrNotFound):
		r.sig, r.sigETag = nil, ""
	case errors.Is(err, ErrTooLarge):
		r.sig, r.sigETag = unreadableSignature(), ""
	default:
		return false, timedOut, fmt.Errorf("manifest reader: signature object: %w", err)
	}

	return !bytes.Equal(before, r.sig), false, nil
}

// verifySignature checks the manifest bytes against the signature document held. A manifest that fails is
// rejected, and kept to be checked again when the signature document changes.
func (r *Reader) verifySignature(ctx context.Context, obj Object) bool {
	err := r.verifier.Verify(obj.Bytes, r.sig)
	if err == nil {
		return true
	}

	reason := signatureReason(err)

	r.unsigned = &obj
	r.reject(ctx, OutcomeInvalid, reason)

	return false
}

// recheckSignature runs on a round whose manifest is unchanged (304) while the manifest read last failed its
// verification: the signature object may have been written after it, so the round read it again (changed says that it
// differs from the one held), and when it changed the manifest is verified again. It reports whether the manifest was
// accepted now. A failed request is not here: the round reports it as a failed poll and the next round tries again.
func (r *Reader) recheckSignature(ctx context.Context, changed bool) bool {
	if r.verifier == nil || r.unsigned == nil || !changed || ctx.Err() != nil {
		return false
	}

	return r.accept(ctx, *r.unsigned, false)
}

// signatureReason maps an error of verification to its closed rejection reason.
func signatureReason(err error) string {
	switch {
	case errors.Is(err, manifestsig.ErrMissing):
		return ReasonSignatureMissing
	case errors.Is(err, manifestsig.ErrMalformed):
		return ReasonSignatureMalformed
	case errors.Is(err, manifestsig.ErrUnknownKey):
		return ReasonSignatureUnknownKey
	case errors.Is(err, manifestsig.ErrInvalid):
		return ReasonSignatureInvalid
	}

	return ReasonSignatureMismatch
}
