package manifestreader

import (
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// MaxUnknownFieldPaths is the maximum number of unknown field paths kept per document in status.
const MaxUnknownFieldPaths = 10

// MaxUnknownFieldPathBytes is the maximum byte length kept for each unknown field path.
const MaxUnknownFieldPathBytes = 128

// Results of the restore of the saved state, in [StateStatus.Restore]. The set is closed.
const (
	// RestoreNone: the restore did not run, or no state hook is installed.
	RestoreNone = ""
	// RestoreRestored: a manifest and all its objects were restored.
	RestoreRestored = "restored"
	// RestorePartial: the manifest was restored, some objects were discarded (missing or corrupt).
	RestorePartial = "partial"
	// RestoreEmpty: there was no usable saved state (empty, other layout version, corrupt manifest).
	RestoreEmpty = "empty"
	// RestoreFailed: the saved state could not be read at all (an unreadable directory).
	RestoreFailed = "failed"
	// RestoreDisabled: the cache directory is not used (it was refused: see [StateStatus.DisabledReason]).
	RestoreDisabled = "disabled"
)

// States of the flush of the parent directories of a cache directory that was created, in
// [StateStatus.ParentSync]. The set is closed; the empty value is "nothing to report".
const (
	// ParentSyncSkipped: a parent could not be opened for the flush for lack of permission. The cache directory is
	// used all the same (it is a cache); after a power loss the directory entry itself may be missing, and the relay
	// then starts as on a first run.
	ParentSyncSkipped = "skipped"
	// ParentSyncPending: a flush failed and is retried by the next write.
	ParentSyncPending = "pending"
)

// StateStatus is what the persistence behind the hooks reports. A hook that is not installed reports the zero value.
type StateStatus struct {
	// LastSave is the time of the last write that ended, zero when none did.
	LastSave time.Time `json:"lastSave"`
	// Restore is a Restore* constant.
	Restore string `json:"restore"`
	// LastSaveError is the closed code of the failure of the last write, empty when it worked.
	LastSaveError string `json:"lastSaveError"`
	// ParentSync is a ParentSync* constant, or empty.
	ParentSync string `json:"parentSync"`
	// DisabledReason is the closed code of the refusal of the cache directory (with [RestoreDisabled]).
	DisabledReason string `json:"disabledReason"`
	// Saves and SaveErrors count the writes that ended, and the ones that failed.
	Saves      uint64 `json:"saves"`
	SaveErrors uint64 `json:"saveErrors"`
	// PartialSaves counts the writes that kept only part of the objects because of the byte budget; they are
	// not errors, and LastSavePartial tells that the last write was one.
	PartialSaves uint64 `json:"partialSaves"`
	// RestoredObjects and DiscardedObjects count the saved objects that were restored and the ones that were
	// discarded as missing or corrupt.
	RestoredObjects  int `json:"restoredObjects"`
	DiscardedObjects int `json:"discardedObjects"`
	// Enabled tells that a state hook is installed.
	Enabled bool `json:"enabled"`
	// LastSavePartial tells that the last write kept only part of the objects (the byte budget).
	LastSavePartial bool `json:"lastSavePartial"`
	// Pending tells that a write is queued or running.
	Pending bool `json:"pending"`
}

// CapUnknownFieldPaths returns at most [MaxUnknownFieldPaths] unknown field paths, each sanitized by replacing
// control characters with spaces and truncated to [MaxUnknownFieldPathBytes] bytes on a valid UTF-8 boundary.
func CapUnknownFieldPaths(paths []string) []string {
	if len(paths) == 0 {
		return nil
	}

	limit := min(len(paths), MaxUnknownFieldPaths)
	out := make([]string, 0, limit)

	for _, path := range paths[:limit] {
		out = append(out, sanitizeUnknownFieldPath(path, MaxUnknownFieldPathBytes))
	}

	return out
}

func sanitizeUnknownFieldPath(path string, maxBytes int) string {
	var builder strings.Builder

	for _, r := range path {
		if unicode.IsControl(r) {
			r = ' '
		}

		if builder.Len()+utf8.RuneLen(r) > maxBytes {
			break
		}

		builder.WriteRune(r)
	}

	return builder.String()
}
