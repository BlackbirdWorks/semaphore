package mongostore

import (
	"context"
	"errors"
	"log/slog"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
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
	msgFailing     = "mongodb collection: the statement of the incremental read keeps failing while the plain read " +
		"works; every pass reads the whole collection and the statement is asked again at every backstop interval"
	msgFailingGone = "mongodb collection: the statement of the incremental read answers again; reads only the " +
		"documents changed since the last pass"
	msgStaleGone = "mongodb collection: the update times are kept current again; reads only the documents changed " +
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

// failureClass names the class of a failed statement the way the package classifies its errors: a fixed text, never the
// text of the driver, which names hosts.
func failureClass(ctx context.Context, err error) string {
	failure, ok := errors.AsType[*objectstore.FetchError](classify(ctx, err))
	if ok && failure.Err != nil {
		return failure.Err.Error()
	}

	return ErrUnavailable.Error()
}

// settleFailed counts a statement that failed with an error that says nothing about the index, on a file known to be
// opted in. The next pass asks again; after failuresBeforeBackoff failures in a row the statement is asked once in a
// backstop interval. From failuresBeforeWarn failures in a row the state is logged once (WARN, the class of the
// error only) and shown as the cause statementFailing.
func (s *Store) settleFailed(ctx context.Context, state *fileState, file string, err error) {
	state.failures++

	if state.failures >= failuresBeforeBackoff {
		state.tried, state.asked = true, s.elapsed()
	}

	defer state.publish()

	if state.failures < failuresBeforeWarn || state.failing {
		return
	}

	state.failing = true

	logctx.From(ctx).LogAttrs(ctx, slog.LevelWarn, msgFailing,
		append(s.collectionAttrs(file), slog.String("class", failureClass(ctx, err)))...)
}

// settleAnswered ends a run of failed statements: the server answered. One INFO when the run had been logged.
func (s *Store) settleAnswered(ctx context.Context, state *fileState, file string) {
	was := state.failing
	state.failures, state.failing = 0, false

	defer state.publish()

	if was {
		logctx.From(ctx).LogAttrs(ctx, slog.LevelInfo, msgFailingGone, s.collectionAttrs(file)...)
	}
}

// probeFailed handles a probe that failed with an error that says nothing about the index. A file of unknown mode
// stays unknown and is asked again at the next pass (it is served as a file that did not opt in meanwhile), until
// failuresBeforeBackoff failures in a row; a file known not to opt in waits for the backstop interval; a file known
// to be opted in counts as a failed statement.
func (s *Store) probeFailed(ctx context.Context, state *fileState, file string, err error) {
	switch state.mode {
	case modeReady:
		s.settleFailed(ctx, state, file, err)
	case modeLegacy:
		state.tried, state.asked = true, s.elapsed()
	default:
		state.failures++

		if state.failures >= failuresBeforeBackoff {
			state.tried, state.asked = true, s.elapsed()
		}
	}
}

// settleIndexGone is the answer "no index" (or no right to aggregate). A file that was opted in is told by the one WARN
// of the mode change: the end of a refusal or of a run of failures is not announced as if the statement were accepted.
func (s *Store) settleIndexGone(ctx context.Context, state *fileState, file string) {
	state.failures, state.failing = 0, false

	if state.mode == modeReady {
		state.refused = false
	} else {
		s.settleRefused(ctx, state, file, false)
	}

	s.settleMode(ctx, state, file, modeLegacy)
}
