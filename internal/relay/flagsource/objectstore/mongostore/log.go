package mongostore

import (
	"context"
	"log/slog"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const (
	msgLegacy = "mongodb collection: no document has an updatedAt date; every pass reads the whole collection. " +
		"To read only what changed, set updatedAt in every document (see the MongoDB page)"
	msgPartial = "mongodb collection: some documents have no updatedAt date; every pass reads the whole collection " +
		"until every document has one"
	msgReady = "mongodb collection: reads only the documents changed since the last pass"
	msgStale = "mongodb collection: a document changed and kept its updatedAt, so the update times of this collection " +
		"did not change with its content; every pass reads the whole collection until a later check shows they do"
	msgStaleGone = "mongodb collection: the update times are kept current again; reads only the documents changed " +
		"since the last pass"
)

// collectionAttrs are the attributes that name the collection of a line: configuration only, never a document.
func (s *Store) collectionAttrs(file string) []slog.Attr {
	return []slog.Attr{slog.String("database", s.name), slog.String("collection", file)}
}

// settleMode keeps what a full read showed of the update times of the file and logs a change of it, once: INFO for a
// collection without the field, which is how every existing deployment starts and still works; WARN for one that
// read deltas and lost what it needs, or whose documents are only partly stamped.
func (s *Store) settleMode(ctx context.Context, file string, mode readMode, got *harvest) {
	s.mu.Lock()
	before := s.modes[file]
	s.modes[file] = mode
	s.mu.Unlock()

	if before == mode || mode == modeUnknown {
		return
	}

	logger := logctx.From(ctx)
	attrs := s.collectionAttrs(file)

	switch mode {
	case modeLegacy:
		level := slog.LevelInfo
		if before == modeReady {
			level = slog.LevelWarn
		}

		logger.LogAttrs(ctx, level, msgLegacy, attrs...)
	case modePartial:
		logger.LogAttrs(ctx, slog.LevelWarn, msgPartial, append(attrs, slog.Int("documents", got.unstamped))...)
	case modeReady:
		logger.LogAttrs(ctx, slog.LevelInfo, msgReady, attrs...)
	case modeUnknown:
	}
}

// logStale logs that a collection is read in full at every pass because its update times are not kept current.
func (s *Store) logStale(ctx context.Context, file string) {
	logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn, msgStale, s.collectionAttrs(file)...)
}

// logStaleGone logs that the update times are trusted again.
func (s *Store) logStaleGone(ctx context.Context, file string) {
	logctx.From(ctx).LogAttrs(ctx, slog.LevelInfo, msgStaleGone, s.collectionAttrs(file)...)
}
