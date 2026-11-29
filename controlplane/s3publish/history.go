package s3publish

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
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
//
// With a signer it never signs bytes it did not produce. The manifest in the bucket is signed (and so is its history
// copy) only when same says that it lists exactly the objects of this publication and the bytes are what this
// publisher would write for them. Otherwise it is a predecessor that someone else may have written: its history copy
// gets the signatures that the live signature document already holds for exactly these bytes (copied, never made),
// and no signature when it holds none; a warning in res says so.
func (p *Publisher) healHistory(ctx context.Context, cur *current, dryRun, same bool, res *Result) error {
	if dryRun || cur == nil || cur.manifest == nil {
		return nil
	}

	own, err := p.signLive(ctx, cur, same, res)
	if err != nil {
		return err
	}

	generation := cur.manifest.Generation
	key := p.HistoryKey(generation)
	res.HistoryKey = key

	held, _, err := p.read(ctx, key, "", p.cfg.MaxManifestBytes)

	switch {
	case isNotFound(err):
		err = p.putHistory(ctx, key, cur.body)
		if err != nil {
			return err
		}
	case errors.Is(err, errTooLarge):
		return fmt.Errorf("%w: %s is over the limit of %d bytes", ErrHistoryConflict, key, p.cfg.MaxManifestBytes)
	case err != nil:
		return fmt.Errorf("%w: %w", ErrHistory, err)
	case !bytes.Equal(held, cur.body):
		return fmt.Errorf("%w: %s", ErrHistoryConflict, key)
	}

	return p.predecessorSignature(ctx, key, cur, own, res)
}

// signLive signs the manifest in the bucket when it is one that this publisher would write (see healHistory), and
// reports whether it did. A manifest that is not is left as it is, with a warning when the publication leaves it live.
func (p *Publisher) signLive(ctx context.Context, cur *current, same bool, res *Result) (bool, error) {
	own := same && p.reproduces(cur)

	switch {
	case own:
		// the manifest that is live also has its signature, whatever signed it before
		return true, p.ensureSignature(ctx, p.cfg.ManifestKey, cur.body)
	case same && p.cfg.Signer != nil:
		res.Warnings = append(res.Warnings, fmt.Sprintf(
			"the manifest %s was not written by this publisher (generation %d): it is not signed; "+
				"publish a change, or an explicit higher --generation, to replace it with a signed one",
			p.cfg.ManifestKey, cur.manifest.Generation))
	}

	return false, nil
}

// predecessorSignature gives the history copy of the manifest in the bucket its signatures: the signature of the
// publisher when own (the bytes are what it writes), else the entries copied from the signature document of the live
// manifest.
func (p *Publisher) predecessorSignature(ctx context.Context, key string, cur *current, own bool, res *Result) error {
	if p.cfg.Signer == nil {
		return nil
	}

	if own {
		return p.historySignature(ctx, key, cur.body)
	}

	carried, err := p.carrySignature(ctx, p.cfg.ManifestKey, key, cur.body)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrHistory, err)
	}

	if !carried {
		res.Warnings = append(res.Warnings, fmt.Sprintf(
			"the history copy %s (generation %d) is stored unsigned: the signature document of %s holds no signature "+
				"for these bytes, and the publisher signs only what it wrote itself; rolling back to it needs "+
				"--sign-unverified-content",
			key, cur.manifest.Generation, p.cfg.ManifestKey))
	}

	return nil
}

// reproduces reports whether the manifest read is byte for byte what this publisher writes for its channel,
// generation, creation time and objects.
func (p *Publisher) reproduces(cur *current) bool {
	manifest := &controlplane.Manifest{
		APIVersion: controlplane.APIVersion, Kind: controlplane.DocumentKindManifest, Channel: p.cfg.Channel,
		Generation: cur.manifest.Generation, CreatedAt: cur.manifest.CreatedAt,
		Objects: slices.Clone(cur.manifest.Objects),
	}

	body, _, err := p.marshalManifest(manifest)

	return err == nil && bytes.Equal(body, cur.body)
}

// manifestContentType is the content type of the manifest and of its history copies.
func (p *Publisher) manifestContentType() string {
	if strings.HasSuffix(p.cfg.ManifestKey, ".json") {
		return contentType(controlplane.FormatJSON)
	}

	return contentType(controlplane.FormatYAML)
}
