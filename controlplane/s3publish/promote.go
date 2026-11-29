package s3publish

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/controlplane"
)

// PromoteRequest asks for the objects that a source channel serves to be published as a new generation of the
// channel of the Publisher (the target).
type PromoteRequest struct {
	// CreatedAt is written in the new manifest (informational); nil omits it.
	CreatedAt *time.Time
	// From is the source channel. It is checked like Config.Channel and must differ from it.
	From string
	// FromManifestKey is the manifest key of the source channel. Default: ManifestKeyFor(Config.Prefix, From).
	// It must differ from the manifest key of the target.
	FromManifestKey string
	// Generation is the generation to write on the target. Zero means the generation of the target plus one (1 for a
	// created target). An explicit value must be higher than the generation of the target. It is independent of the
	// generation of the source.
	Generation uint64
	// CreateTarget allows Promote to write the first manifest of the target channel. Without it a target without a
	// manifest is ErrNoTarget, so that a mistyped channel name does not create a channel.
	CreateTarget bool
	// DryRun makes the same reads and checks, and no write.
	DryRun bool
	// SignUnverified lets Promote sign a new generation made from a source manifest that has no valid signature by a
	// trusted key (otherwise ErrUnverified, when Config.Signer is set). Off by default: it signs content that nobody
	// vouched for, so set it only after the source manifest was inspected. A warning in Result.Warnings records it.
	SignUnverified bool
}

// Promote writes a new, higher generation of the target channel whose objects equal the ones that the manifest of
// the source channel lists now. It checks that every one of these objects, in the bucket of this Publisher, exists
// with the listed size and checksum (as Rollback does), and writes the manifest with the conditional write of
// Publish, then its history copy. No object is uploaded. The generation is the one of the target plus one, whatever
// the generation of the source is. Nothing is written when the target already lists these objects (Result.Changed
// is false). The errors are ErrNoSource, ErrNoTarget, ErrUnverified, ErrChannelMismatch (a manifest key holds
// another channel), ErrObjectMissing, ErrObjectMismatch, ErrGeneration, ErrConflict, ErrHistory, ErrInvalid,
// ErrConfig and *OperationError. Objects of other connections are listed in Result.Skipped, unchecked.
func (p *Publisher) Promote(ctx context.Context, req PromoteRequest) (*Result, error) {
	counted := &counter{API: p.api}

	res, err := (&Publisher{api: counted, cfg: p.cfg}).copyChannel(ctx, &req)
	if res != nil {
		res.Requests = counted.requests()
	}

	return res, err
}

func (p *Publisher) copyChannel(ctx context.Context, req *PromoteRequest) (*Result, error) {
	source, err := p.sourceOf(req)
	if err != nil {
		return nil, err
	}

	src, err := source.readManifest(ctx, false)
	if err != nil {
		return nil, err
	}

	if src == nil {
		return nil, fmt.Errorf("%w: channel %q at %s", ErrNoSource, req.From, source.cfg.ManifestKey)
	}

	cur, err := p.readManifest(ctx, false)
	if err != nil {
		return nil, err
	}

	if cur == nil && !req.CreateTarget {
		return nil, fmt.Errorf("%w: channel %q at %s (to create it, allow creating the target)",
			ErrNoTarget, p.cfg.Channel, p.cfg.ManifestKey)
	}

	res := &Result{
		Channel: p.cfg.Channel, ManifestKey: p.cfg.ManifestKey, DryRun: req.DryRun, PromotedFrom: req.From,
		SourceGeneration: src.manifest.Generation,
	}

	if cur != nil {
		res.Previous = cur.manifest.Generation
		res.Generation = cur.manifest.Generation
		res.ManifestETag = cur.etag
	}

	// the new manifest is signed, so the manifest it is made from must be one that a trusted key signed
	err = source.requireSigned(ctx, source.cfg.ManifestKey, src.body, req.SignUnverified, res)
	if err != nil {
		return nil, err
	}

	err = p.checkObjects(ctx, src.manifest, res)
	if err != nil {
		return nil, err
	}

	if cur != nil && slices.Equal(cur.manifest.Objects, src.manifest.Objects) {
		// Nothing to write; the live manifest still gets its history copy if that is missing.
		return res, p.healHistory(ctx, cur, req.DryRun, true, res)
	}

	return p.writePromoted(ctx, req, src.manifest, cur, res)
}

// writePromoted writes the manifest of the target with the objects of the source, unless the request is a dry run.
func (p *Publisher) writePromoted(
	ctx context.Context, req *PromoteRequest, src *controlplane.Manifest, cur *current, res *Result,
) (*Result, error) {
	generation, _, err := nextGeneration(cur, src.Objects, req.Generation)
	if err != nil {
		return nil, err
	}

	res.Generation = generation
	res.Changed = true

	if req.DryRun {
		return res, nil
	}

	err = p.healHistory(ctx, cur, false, false, res)
	if err != nil {
		return nil, err
	}

	manifest := &controlplane.Manifest{
		APIVersion: controlplane.APIVersion, Kind: controlplane.DocumentKindManifest, Channel: p.cfg.Channel,
		Generation: generation, CreatedAt: req.CreatedAt, Objects: slices.Clone(src.Objects),
	}

	etag, body, err := p.writeManifest(ctx, manifest, cur)
	if err != nil {
		return nil, err
	}

	res.ManifestETag = etag
	res.Written = true

	return res, p.writeHistory(ctx, generation, body, res)
}

// sourceOf returns a view of the publisher on the source channel, after the checks of the request.
func (p *Publisher) sourceOf(req *PromoteRequest) (*Publisher, error) {
	err := CheckChannel(req.From)
	if err != nil {
		return nil, fmt.Errorf("%w: source channel", err)
	}

	if req.From == p.cfg.Channel {
		return nil, fmt.Errorf("%w: the source and the target are both channel %q", ErrInvalid, req.From)
	}

	cfg := p.cfg
	cfg.Channel = req.From
	cfg.ManifestKey = req.FromManifestKey

	if cfg.ManifestKey == "" {
		cfg.ManifestKey = ManifestKeyFor(cfg.Prefix, req.From)
	}

	if cfg.ManifestKey == p.cfg.ManifestKey {
		return nil, fmt.Errorf("%w: the source and the target channels share the manifest key %s",
			ErrInvalid, cfg.ManifestKey)
	}

	return &Publisher{api: p.api, cfg: cfg}, nil
}
