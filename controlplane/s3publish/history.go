package s3publish

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/blackbirdworks/semaphore/controlplane"
)

// HistoryKey returns the key of the write-once history copy of a generation of the channel:
// <prefix>manifests/history/<channel>/<generation>.<ext>. The extension is the format the manifest is written in:
// json when the manifest key ends in ".json", yaml otherwise.
func (p *Publisher) HistoryKey(generation uint64) string {
	ext := ".yaml"
	if strings.HasSuffix(p.cfg.ManifestKey, ".json") {
		ext = ".json"
	}

	return p.cfg.Prefix + "manifests/history/" + p.cfg.Channel + "/" + strconv.FormatUint(generation, 10) + ext
}

// writeHistory writes the history copy of a manifest that is live, create-only. A copy that exists with the same
// bytes is success; one with other bytes is ErrHistoryConflict. Other failures wrap ErrHistory.
func (p *Publisher) writeHistory(ctx context.Context, generation uint64, body []byte, res *Result) error {
	key := p.HistoryKey(generation)
	res.HistoryKey = key

	err := p.putHistory(ctx, key, body)
	if err != nil {
		return err
	}

	return p.historySignature(ctx, key, body)
}

// historySignature gives the history copy at key the signature of its bytes, next to it.
func (p *Publisher) historySignature(ctx context.Context, key string, body []byte) error {
	err := p.ensureSignature(ctx, key, body)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrHistory, err)
	}

	return nil
}

func (p *Publisher) putHistory(ctx context.Context, key string, body []byte) error {
	_, err := p.api.PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String(p.cfg.Bucket), Key: aws.String(key), Body: bytes.NewReader(body),
		ContentType: aws.String(p.manifestContentType()), IfNoneMatch: aws.String(anyETag),
	})

	switch {
	case err == nil:
		return nil
	case isPrecondition(err):
		return p.compareHistory(ctx, key, body)
	}

	return fmt.Errorf("%w: %w", ErrHistory, &OperationError{Operation: opPut, Key: key, Err: err})
}

// compareHistory reads the history copy at key and checks that it holds body.
func (p *Publisher) compareHistory(ctx context.Context, key string, body []byte) error {
	held, _, err := p.read(ctx, key, "", p.cfg.MaxManifestBytes)

	switch {
	case isNotFound(err):
		return fmt.Errorf("%w: %s vanished after a create-only write was refused", ErrHistory, key)
	case errors.Is(err, errTooLarge):
		return fmt.Errorf("%w: %s is over the limit of %d bytes", ErrHistoryConflict, key, p.cfg.MaxManifestBytes)
	case err != nil:
		return fmt.Errorf("%w: %w", ErrHistory, err)
	}

	if !bytes.Equal(held, body) {
		return fmt.Errorf("%w: %s", ErrHistoryConflict, key)
	}

	return nil
}

// healHistory makes sure that the manifest in the bucket has its history copy, from the exact bytes read. It repairs
// a Publish that wrote the manifest and failed before the copy. It does nothing with DryRun or without a manifest.
func (p *Publisher) healHistory(ctx context.Context, cur *current, dryRun bool, res *Result) error {
	if dryRun || cur == nil || cur.manifest == nil {
		return nil
	}

	// the manifest that is live also has its signature, whatever signed it before
	err := p.ensureSignature(ctx, p.cfg.ManifestKey, cur.body)
	if err != nil {
		return err
	}

	generation := cur.manifest.Generation
	key := p.HistoryKey(generation)
	res.HistoryKey = key

	held, _, err := p.read(ctx, key, "", p.cfg.MaxManifestBytes)

	switch {
	case isNotFound(err):
		return p.writeHistory(ctx, generation, cur.body, res)
	case errors.Is(err, errTooLarge):
		return fmt.Errorf("%w: %s is over the limit of %d bytes", ErrHistoryConflict, key, p.cfg.MaxManifestBytes)
	case err != nil:
		return fmt.Errorf("%w: %w", ErrHistory, err)
	}

	if !bytes.Equal(held, cur.body) {
		return fmt.Errorf("%w: %s", ErrHistoryConflict, key)
	}

	return p.historySignature(ctx, key, cur.body)
}

// manifestContentType is the content type of the manifest and of its history copies.
func (p *Publisher) manifestContentType() string {
	if strings.HasSuffix(p.cfg.ManifestKey, ".json") {
		return contentType(controlplane.FormatJSON)
	}

	return contentType(controlplane.FormatYAML)
}
