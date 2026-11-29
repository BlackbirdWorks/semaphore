package s3publish

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/blackbirdworks/semaphore/controlplane/manifestsig"
)

// signatureAttempts is how many times ensureSignature re-reads the signature document after a lost conditional
// write before it gives up with ErrConflict.
const signatureAttempts = 3

// ensureSignature makes sure that the signature document of the manifest bytes at key (key + ".sig") holds a
// signature of body by the configured signer, and does nothing without one. The document keeps the signatures of the
// last manifests, so the write that comes before the manifest never leaves a reader that still holds the old
// manifest without a signature of it. The write is conditional (create-only, or on the ETag read), so a second
// publisher cannot drop an entry that was just added.
func (p *Publisher) ensureSignature(ctx context.Context, key string, body []byte) error {
	signer := p.cfg.Signer
	if signer == nil {
		return nil
	}

	sigKey := manifestsig.KeyFor(key)
	sig := signer.Sign(body)

	for range signatureAttempts {
		done, err := p.putSignature(ctx, sigKey, &sig)
		if err != nil {
			return err
		}

		if done {
			return nil
		}
	}

	return fmt.Errorf("%w: %s", ErrConflict, sigKey)
}

// putSignature is one read and conditional write of the signature document. It reports false when the write lost.
func (p *Publisher) putSignature(ctx context.Context, sigKey string, sig *manifestsig.Signature) (bool, error) {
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

		// a document that cannot be read is replaced: it is not ours to keep
		held, perr := manifestsig.Parse(data)
		if perr == nil {
			doc = held
		}
	}

	if doc.Has(sig.ManifestSHA256, sig.KeyID) {
		return true, nil
	}

	doc.Add(*sig)

	out, err := doc.Marshal()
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
