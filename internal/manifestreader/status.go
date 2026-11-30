package manifestreader

import (
	"time"

	"github.com/blackbirdworks/semaphore/controlplane"
)

// MaxUnknownFieldPaths is the maximum number of unknown field paths kept per document in status.
const MaxUnknownFieldPaths = 10

// MaxUnknownFieldPathBytes is the maximum byte length kept for each unknown field path.
const MaxUnknownFieldPathBytes = 128

// Results of a poll, in [PollStatus.Result]. The set is closed.
const (
	// PollNone is the result before the first round ended.
	PollNone = "none"
	// PollNotModified is a 304 answer to the conditional GET.
	PollNotModified = "not_modified"
	// PollUpdated is a 200 answer that was read: see [ManifestStatus] for what was done with it.
	PollUpdated = "updated"
	// PollNotFound is a 404 answer: the manifest is gone, the previous snapshot stays.
	PollNotFound = "not_found"
	// PollTooLarge is a manifest larger than the byte limit.
	PollTooLarge = "too_large"
	// PollError is any other failed request; Reason says what kind.
	PollError = "error"
)

// Outcomes of the last manifest the reader read, in [ManifestStatus.Outcome]. The set is closed.
const (
	// OutcomeNone: no manifest was read yet.
	OutcomeNone = "none"
	// OutcomeAccepted: the manifest is valid and is the held one.
	OutcomeAccepted = "accepted"
	// OutcomeInvalid: the manifest could not be decoded or is not valid; the previous one stays.
	OutcomeInvalid = "invalid"
	// OutcomeLowerGeneration: the generation is lower than the held one; the manifest is ignored.
	OutcomeLowerGeneration = "lower-generation"
	// OutcomeConflict: same generation as the held one with another object set or checksum (a publisher bug);
	// the manifest is rejected.
	OutcomeConflict = "generation-conflict"
	// OutcomeChannelMismatch: the manifest is of another channel than the expected one.
	OutcomeChannelMismatch = "channel-mismatch"
)

// PollStatus describes the last poll.
type PollStatus struct {
	// At is the time the last round ended (the repository clock). It is zero before the first round.
	At time.Time `json:"at"`
	// Result is a Poll* constant.
	Result string `json:"result"`
	// Reason is the closed code of a failed poll (a Reason* constant of the store or the reader), else empty.
	Reason string `json:"reason"`
}

// ManifestStatus describes the manifest the reader holds and the last one it read.
type ManifestStatus struct {
	// At is when the reader processed the last manifest (accepted or rejected), zero when none was read yet.
	At time.Time `json:"at,omitzero"`
	// Outcome is an Outcome* constant: what happened to the last manifest the reader read. A 304 does not
	// change it: it confirms the same bytes.
	Outcome string `json:"outcome"`
	// Reason is the closed code of the problem (a controlplane validation code, "decode", "unsupported-version",
	// "wrong-kind", "too-many-objects", ...), empty when accepted.
	Reason string `json:"reason"`
	// Channel and Generation are those of the held manifest, zero before the first accepted one.
	Channel string `json:"channel"`
	// UnknownFieldPaths lists the first MaxUnknownFieldPaths field paths of the held manifest that this version
	// does not know (never field values).
	UnknownFieldPaths []string `json:"unknownFieldPaths,omitempty"`
	Generation        uint64   `json:"generation"`
	// Objects is the number of objects of the held manifest.
	Objects int `json:"objects"`
	// UnknownFields counts the fields of the held manifest that this version does not know.
	UnknownFields int `json:"unknownFields"`
}

// ObjectFailure is an object that is not ok. It never holds bytes.
type ObjectFailure struct {
	// Name is the object name of the manifest.
	Name string `json:"name"`
	// State is [StateStale] or [StateMissing].
	State State `json:"state"`
	// Reason is the closed code of the failure.
	Reason string `json:"reason"`
	// Checksum is the listed (wanted) sha256 value.
	Checksum string `json:"checksum"`
	// Retryable tells whether a retry can succeed without a change of configuration.
	Retryable bool `json:"retryable"`
}

// Status is the immutable state of the reader at the end of a round. Take it with [Reader.Status]; never
// change the slice.
type Status struct {
	LastSync time.Time       `json:"lastSync"`
	Poll     PollStatus      `json:"poll"`
	Failures []ObjectFailure `json:"failures"`
	// HookPanics lists the hooks that panicked (recovered), with counts; empty when none.
	HookPanics []HookPanic `json:"hookPanics"`
	// PollResults counts the polls by result (the Poll* constants), sorted by result; results that did not
	// happen are absent.
	PollResults []PollCount `json:"pollResults"`
	// Rejections counts manifest rejections by closed reason, sorted by reason; reasons with zero count are absent.
	Rejections []RejectionCount `json:"rejections,omitempty"`
	Manifest   ManifestStatus   `json:"manifest"`
	State      StateStatus      `json:"state"`
	// Backoff is the backoff state: the consecutive failures of the manifest poll and the wait planned after
	// this round.
	Backoff BackoffStatus `json:"backoff"`
	Counts  Counts        `json:"counts"`
	// Cache is what the reader holds in memory: verified objects, by checksum.
	Cache       CacheStatus `json:"cache"`
	Polls       uint64      `json:"polls"`
	NotModified uint64      `json:"notModified"`
}

// ReasonTotalTooLarge is the [ManifestStatus.Reason] of a manifest whose distinct objects add up to more than
// [Config.MaxTotalBytes]: it is rejected whole, before any object request.
const ReasonTotalTooLarge = "too-large-total"

// Rejection reasons of a manifest whose signature does not pass (only with a [WithSignatureVerifier] reader). They
// carry no key id and no key material.
const (
	// ReasonSignatureMissing: there is no signature document, or it is empty.
	ReasonSignatureMissing = "signature-missing"
	// ReasonSignatureMalformed: the signature document cannot be decoded.
	ReasonSignatureMalformed = "signature-malformed"
	// ReasonSignatureMismatch: no signature in the document is for the bytes of this manifest.
	ReasonSignatureMismatch = "signature-mismatch"
	// ReasonSignatureUnknownKey: the signature for these bytes is by a key id that is not trusted.
	ReasonSignatureUnknownKey = "signature-unknown-key"
	// ReasonSignatureInvalid: a trusted key id signed, and the signature does not verify.
	ReasonSignatureInvalid = "signature-invalid"
)

// RejectionReasons returns the closed, sorted set of reader rejection reasons exported in metrics.
func RejectionReasons() []string {
	return []string{
		OutcomeChannelMismatch,
		"decode",
		string(controlplane.CodeDuplicateName),
		OutcomeConflict,
		OutcomeInvalid,
		string(controlplane.CodeInvalidChecksum),
		string(controlplane.CodeInvalidName),
		string(controlplane.CodeInvalidValue),
		OutcomeLowerGeneration,
		string(controlplane.CodeMissingValue),
		ReasonSignatureInvalid,
		ReasonSignatureMalformed,
		ReasonSignatureMismatch,
		ReasonSignatureMissing,
		ReasonSignatureUnknownKey,
		ReasonTotalTooLarge,
		string(controlplane.CodeTooManyObjects),
		string(controlplane.CodeUnsupportedVersion),
		"wrong-kind",
	}
}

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
