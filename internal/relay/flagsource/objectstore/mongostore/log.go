package mongostore

import (
	"context"
	"log/slog"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const (
	msgReady = "mongodb collection: the index " + updatedIndex + " exists; reads only the documents changed since the " +
		"last pass"
	msgLegacy = "mongodb collection: the index " + updatedIndex + " is gone; every pass reads the whole collection"
	msgBare   = "mongodb collection: a document has no Date updatedAt; every pass reads the whole collection until " +
		"every document has one"
	msgDuplicate = "mongodb collection: a flag name is used by several documents; every pass reads the whole " +
		"collection until each name is used once"
	msgReasonGone = "mongodb collection: every document has a Date updatedAt and each name is used once; reads only " +
		"the documents changed since the last pass"
	msgStale = "mongodb collection: a document changed and its updatedAt did not move forward, so the update times of " +
		"this collection are not kept current; every pass reads the whole collection until a later check shows they are"
	msgRefused = "mongodb collection: the server refuses the statement of the incremental read; every pass reads the " +
		"whole collection until it is accepted"
	msgRefusedGone = "mongodb collection: the server accepts the statement of the incremental read again"
	msgStaleGone   = "mongodb collection: the update times are kept current again; reads only the documents changed " +
		"since the last pass"
)

// collectionAttrs are the attributes that name the collection of a line: configuration only, never a document.
func (s *Store) collectionAttrs(file string) []slog.Attr {
	return []slog.Attr{slog.String("database", s.name), slog.String("collection", file)}
}

// settleMode keeps what the server answered of the opt-in of the file and logs a change of it, once: INFO when the
// index appears, WARN when it is gone. A collection that never had the index logs nothing: it is how every existing
// deployment starts.
func (s *Store) settleMode(ctx context.Context, state *fileState, file string, mode readMode) {
	before := state.mode
	state.mode, state.asked = mode, s.elapsed()
	state.hadIndex = state.hadIndex || mode == modeReady

	defer state.publish()

	logger := logctx.From(ctx)

	switch {
	case before == mode:
	case mode == modeReady:
		logger.LogAttrs(ctx, slog.LevelInfo, msgReady, s.collectionAttrs(file)...)
	case before == modeReady:
		logger.LogAttrs(ctx, slog.LevelWarn, msgLegacy, s.collectionAttrs(file)...)
	}
}

// settleReason keeps why an opted in collection is read in full at every pass, and logs a change of it, once.
func (s *Store) settleReason(ctx context.Context, state *fileState, file string, now reason, count int) {
	before := state.reason
	state.reason = now

	defer state.publish()

	logger := logctx.From(ctx)

	attrs := append(s.collectionAttrs(file), slog.Int("documents", count))

	switch {
	case before == now:
	case now == reasonBare:
		logger.LogAttrs(ctx, slog.LevelWarn, msgBare, attrs...)
	case now == reasonDuplicate:
		logger.LogAttrs(ctx, slog.LevelWarn, msgDuplicate, attrs...)
	default:
		logger.LogAttrs(ctx, slog.LevelInfo, msgReasonGone, s.collectionAttrs(file)...)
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

// settleRefused keeps whether the server refuses the statement for a reason other than the missing index, and logs a
// change of it, once: ERROR when it begins, INFO when it ends.
func (s *Store) settleRefused(ctx context.Context, state *fileState, file string, refused bool) {
	before := state.refused
	state.refused = refused

	defer state.publish()

	logger := logctx.From(ctx)

	switch {
	case before == refused:
	case refused:
		logger.LogAttrs(ctx, slog.LevelError, msgRefused, s.collectionAttrs(file)...)
	default:
		logger.LogAttrs(ctx, slog.LevelInfo, msgRefusedGone, s.collectionAttrs(file)...)
	}
}
