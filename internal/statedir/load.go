package statedir

import (
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/cachestate"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// restore is the Restore hook: it loads the saved snapshot and the objects that verify, and nothing else.
func (s *Store) restore(ctx context.Context) (*cachestate.Restored, error) {
	s.ioMu.Lock()
	defer s.ioMu.Unlock()

	restored, discarded, err := s.load(ctx)

	result := cachestate.RestoreRestored

	switch {
	case err != nil:
		result = cachestate.RestoreFailed
	case restored == nil:
		result = cachestate.RestoreEmpty
	case discarded > 0:
		result = cachestate.RestorePartial
	}

	s.mu.Lock()
	s.st.Restore = result
	s.st.DiscardedObjects = discarded

	if restored != nil {
		s.st.RestoredObjects = len(restored.Objects)
	}

	s.mu.Unlock()

	if err != nil {
		return nil, err
	}

	if restored == nil {
		return nil, cachestate.ErrNothingRestored
	}

	return restored, nil
}

// envelopeLimit is the largest state file: the base64 of the largest snapshot, and the entries of the largest
// number of objects.
func (s *Store) envelopeLimit() int64 {
	return s.maxSnap/3*4 + 4 + int64(s.maxObjs)*envelopeEntry*2 + envelopeSlack
}

// readState reads the state file: snapshot.json, or when there is none the file of earlier versions (legacy is true
// then, and the snapshot is under the key "manifest").
func (s *Store) readState() ([]byte, bool, error) {
	raw, err := s.root.ReadFile(snapshotFile, s.envelopeLimit())
	if !errors.Is(err, fs.ErrNotExist) {
		return raw, false, wrapRead(err)
	}

	raw, err = s.root.ReadFile(legacyStateFile, s.envelopeLimit())

	return raw, true, wrapRead(err)
}

// wrapRead gives the error of a read of the state file the frame of this package, and keeps its cause.
func wrapRead(err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("statedir: read state: %w", err)
}

// load reads the directory. It returns nil without an error when there is no usable state (nothing saved, a
// state file that is not a regular file, is too large or fails its digest), and an error when the directory
// cannot be read.
func (s *Store) load(ctx context.Context) (*cachestate.Restored, int, error) {
	raw, legacy, err := s.readState()

	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, 0, nil
	case errors.Is(err, ErrNotRegular), errors.Is(err, ErrFileTooLarge):
		s.log.LogAttrs(ctx, slog.LevelWarn, "cache directory: the saved state is not usable, starting empty")

		return nil, 0, nil
	case err != nil:
		return nil, 0, err
	}

	var env envelope

	if !s.validEnvelope(raw, legacy, &env) {
		s.log.LogAttrs(
			ctx,
			slog.LevelWarn,
			"cache directory: the cached copy of the flag data is corrupt, starting empty",
		)

		return nil, 0, nil
	}

	restored := &cachestate.Restored{ETag: env.ETag, Snapshot: env.Snapshot}
	objects := make(map[string]struct{}, len(env.Objects))
	discarded := 0

	for _, ref := range env.Objects {
		// a cancelled load stops between the files: nothing is half restored
		err = ctx.Err()
		if err != nil {
			return nil, 0, fmt.Errorf("statedir: restore: %w", err)
		}

		content, ok := s.readObject(ref)
		if !ok {
			discarded++

			continue
		}

		restored.Objects = append(restored.Objects, content)
		objects[ref.Sum] = struct{}{}
	}

	for _, ref := range env.Stale {
		if _, ok := objects[ref.Sum]; ok {
			restored.Stale = append(restored.Stale, cachestate.StaleObject{
				Name: ref.Name, Kind: ref.Kind, Format: ref.Format,
				Checksum: flagspec.Checksum{Algorithm: ref.Algorithm, Value: ref.Sum},
			})
		}
	}

	if discarded > 0 {
		s.log.LogAttrs(ctx, slog.LevelWarn, "cache directory: objects discarded, they are fetched again",
			slog.Int("count", discarded))
	}

	s.layout = true
	s.disk = diskState{objects: objects, digest: env.Digest}

	if legacy {
		// the next save writes snapshot.json even when nothing changed, and then removes the file it read
		s.disk.digest = ""
		s.legacy = true
	}

	return restored, discarded, nil
}

// validEnvelope decodes the state file and checks its version, the bounds of its lists, the form of its
// entries, their order and its digest. A legacy file keeps its snapshot under the key "manifest".
func (s *Store) validEnvelope(raw []byte, legacy bool, env *envelope) bool {
	err := jsonv2.Unmarshal(raw, env, jsonkit.Lenient())

	if legacy {
		env.Snapshot = env.Legacy
	}

	env.Legacy = nil

	if err != nil || env.Version != layoutVersion || len(env.Objects) > s.maxObjs || len(env.Stale) > s.maxObjs ||
		int64(len(env.Snapshot)) > s.maxSnap {
		return false
	}

	return s.validObjects(env.Objects) && validStale(env.Stale) &&
		digestOf(env.ETag, env.Snapshot, env.Objects, env.Stale) == env.Digest
}

// validObjects checks that the objects are checksums in order, with a size within the object bound.
func (s *Store) validObjects(refs []objectRef) bool {
	for i, ref := range refs {
		if !isSum(ref.Sum) || ref.Size < 1 || ref.Size > s.maxObj || (i > 0 && refs[i-1].Sum >= ref.Sum) {
			return false
		}
	}

	return true
}

// validStale checks that the stale names are in order and name a checksum.
func validStale(refs []staleRef) bool {
	for i, ref := range refs {
		if !isSum(ref.Sum) || (i > 0 && refs[i-1].Name > ref.Name) {
			return false
		}
	}

	return true
}

// readObject returns the content of the object file of ref when it is a regular file of the recorded size and
// its sha256 is the checksum.
func (s *Store) readObject(ref objectRef) ([]byte, bool) {
	content, err := s.root.ReadFile(objectsDir+"/"+ref.Sum, ref.Size)
	if err != nil || int64(len(content)) != ref.Size {
		return nil, false
	}

	if flagspec.ChecksumOf(content).Value != ref.Sum {
		return nil, false
	}

	return content, true
}
