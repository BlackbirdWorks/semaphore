package s3publish

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/blackbirdworks/semaphore/controlplane"
)

// RollbackRequest asks for the objects of an older generation to be published again as a new generation.
type RollbackRequest struct {
	// CreatedAt is written in the new manifest (informational); nil omits it.
	CreatedAt *time.Time
	// To is the generation to restore. It must be at least 1 and not above the generation in the bucket.
	To uint64
	// Generation is the generation to write. Zero means the generation in the bucket plus one. An explicit value must
	// be higher than the generation in the bucket.
	Generation uint64
	// DryRun makes the same reads and checks, and no write.
	DryRun bool
	// SignUnverified lets Rollback sign a new generation made from a history copy that has no valid signature by a
	// trusted key (otherwise ErrUnverified, when Config.Signer is set). Off by default: it signs content that nobody
	// vouched for, so set it only after the history copy was inspected. A warning in Result.Warnings records it.
	SignUnverified bool
}

// Rollback writes a new, higher generation whose objects equal the ones of generation req.To. It reads the history
// copy of that generation (with a signer it must carry a valid signature by a trusted key), checks that every object
// it lists, in the bucket of this Publisher, still exists with the listed size and checksum, and writes the manifest
// with the conditional write of Publish. No object is uploaded: objects are immutable. Nothing is written when the
// bucket already holds these objects (Result.Changed is false). The errors are ErrNoManifest, ErrGeneration,
// ErrNoHistory, ErrHistoryCorrupt, ErrUnverified, ErrObjectMissing, ErrObjectMismatch, ErrConflict, ErrHistory and
// *OperationError. Objects of other connections are listed in Result.Skipped, unchecked.
func (p *Publisher) Rollback(ctx context.Context, req RollbackRequest) (*Result, error) {
	counted := &counter{API: p.api}

	res, err := (&Publisher{api: counted, cfg: p.cfg}).restore(ctx, &req)
	if res != nil {
		res.Requests = counted.requests()
	}

	return res, err
}

func (p *Publisher) restore(ctx context.Context, req *RollbackRequest) (*Result, error) {
	if req.To < 1 {
		return nil, fmt.Errorf("%w: the generation to roll back to must be 1 or more", ErrInvalid)
	}

	cur, err := p.readManifest(ctx, false)
	if err != nil {
		return nil, err
	}

	if cur == nil {
		return nil, fmt.Errorf("%w: %s", ErrNoManifest, p.cfg.ManifestKey)
	}

	if req.To > cur.manifest.Generation {
		return nil, fmt.Errorf("%w: cannot roll back to generation %d, the bucket holds %d",
			ErrGeneration, req.To, cur.manifest.Generation)
	}

	target, targetBody, err := p.readHistory(ctx, req.To)
	if err != nil {
		return nil, err
	}

	res := &Result{
		Channel: p.cfg.Channel, ManifestKey: p.cfg.ManifestKey, DryRun: req.DryRun, RolledBackTo: req.To,
		Previous: cur.manifest.Generation, Generation: cur.manifest.Generation, ManifestETag: cur.etag,
	}

	// the new manifest is signed, so the copy it is made from must be one that a trusted key signed
	err = p.requireSigned(ctx, p.HistoryKey(req.To), targetBody, req.SignUnverified, res)
	if err != nil {
		return nil, err
	}

	err = p.checkObjects(ctx, target, res)
	if err != nil {
		return nil, err
	}

	if slices.Equal(cur.manifest.Objects, target.Objects) {
		// Nothing to write; the live manifest still gets its history copy if that is missing.
		return res, p.healHistory(ctx, cur, req.DryRun, true, res)
	}

	generation, _, err := nextGeneration(cur, target.Objects, req.Generation)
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
		Generation: generation, CreatedAt: req.CreatedAt, Objects: slices.Clone(target.Objects),
	}

	etag, body, err := p.writeManifest(ctx, manifest, cur)
	if err != nil {
		return nil, err
	}

	res.ManifestETag = etag
	res.Written = true

	return res, p.writeHistory(ctx, generation, body, res)
}

// readHistory reads and decodes the history copy of a generation and checks that it is that generation of this
// channel.
func (p *Publisher) readHistory(ctx context.Context, generation uint64) (*controlplane.Manifest, []byte, error) {
	key := p.HistoryKey(generation)

	body, _, err := p.read(ctx, key, "", p.cfg.MaxManifestBytes)

	switch {
	case isNotFound(err):
		return nil, nil, fmt.Errorf("%w: %s", ErrNoHistory, key)
	case errors.Is(err, errTooLarge):
		return nil, nil, fmt.Errorf("%w: %s is over the limit of %d bytes",
			ErrHistoryCorrupt, key, p.cfg.MaxManifestBytes)
	case err != nil:
		return nil, nil, err
	}

	manifest, err := p.decodeManifest(body)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: %s: %w", ErrHistoryCorrupt, key, err)
	}

	if manifest.Generation != generation || manifest.Channel != p.cfg.Channel {
		return nil, nil, fmt.Errorf("%w: %s holds channel %q generation %d, want channel %q generation %d",
			ErrHistoryCorrupt, key, manifest.Channel, manifest.Generation, p.cfg.Channel, generation)
	}

	return manifest, body, nil
}

// checkObjects checks that every object of the manifest, in this bucket, exists with the listed size and checksum.
// The error of the first entry in manifest order wins.
func (p *Publisher) checkObjects(ctx context.Context, manifest *controlplane.Manifest, res *Result) error {
	var items []*planned

	seen := map[string]bool{}

	for i := range manifest.Objects {
		obj := &manifest.Objects[i]

		if obj.Connection != p.cfg.Connection {
			res.Skipped = append(res.Skipped, obj.Name)

			continue
		}

		raw, err := hex.DecodeString(obj.Checksum.Value)
		if err != nil {
			return fmt.Errorf("%w: object %s: checksum: %w", ErrHistoryCorrupt, obj.Name, err)
		}

		if !seen[obj.Key] {
			seen[obj.Key] = true

			items = append(items, &planned{entry: obj, sha64: base64.StdEncoding.EncodeToString(raw)})
		}
	}

	err := p.parallel(ctx, len(items), func(ctx context.Context, i int) error {
		found, err := p.exists(ctx, items[i])
		if err != nil {
			return err
		}

		if !found {
			return fmt.Errorf("%w: %s (%s)", ErrObjectMissing, items[i].entry.Name, items[i].entry.Key)
		}

		return nil
	})
	if err != nil {
		return err
	}

	for i := range manifest.Objects {
		obj := &manifest.Objects[i]
		if obj.Connection == p.cfg.Connection {
			res.Objects = append(
				res.Objects,
				ObjectResult{Name: obj.Name, Key: obj.Key, Size: obj.Size, Status: StatusPresent},
			)
		}
	}

	res.Present = len(items)

	return nil
}
