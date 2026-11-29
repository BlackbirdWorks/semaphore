package s3publish

import (
	"errors"
	"fmt"
)

// Sentinel errors of the package. Test them with [errors.Is].
var (
	// ErrInvalid wraps every validation failure of the documents, the manifest or the configuration: nothing was
	// written. The wrapped error is the controlplane error.
	ErrInvalid = errors.New("s3publish: invalid documents")
	// ErrConfig is returned by New for an unusable configuration.
	ErrConfig = errors.New("s3publish: invalid configuration")
	// ErrConflict is returned when another publisher changed the manifest after it was read (HTTP 412, 409, or the
	// manifest was deleted). The bucket holds a complete state; re-read and publish again.
	ErrConflict = errors.New("s3publish: the manifest changed since it was read")
	// ErrGeneration is returned when the requested generation does not strictly increase over the manifest in the
	// bucket.
	ErrGeneration = errors.New("s3publish: generation does not increase")
	// ErrChannelMismatch is returned when the manifest in the bucket belongs to another channel.
	ErrChannelMismatch = errors.New("s3publish: the manifest in the bucket has another channel")
	// ErrPreviousManifest is returned when the manifest in the bucket cannot be read, is invalid or is over the
	// current limits, so its generation is unknown. The publisher does not overwrite it unless
	// Request.ReplaceInvalidManifest is set with an explicit generation.
	ErrPreviousManifest = errors.New("s3publish: the manifest in the bucket is not readable")
	// ErrObjectMismatch is returned when an object exists under its content-addressed key with another size or
	// checksum. The publisher never overwrites an object.
	ErrObjectMismatch = errors.New("s3publish: an object exists with other content")
	// ErrLimit is wrapped by the errors for what the relay reader would reject: an empty object, an object, a total
	// or a manifest over its limit. A publication refused for it also matches ErrInvalid.
	ErrLimit = errors.New("s3publish: over a limit of the reader")
	// ErrManifestKey is returned when the key of an object, which its content decides, is the key of the manifest:
	// the manifest would overwrite the object it lists. Choose another manifest key or prefix.
	ErrManifestKey = errors.New("s3publish: an object has the key of the manifest")
	// ErrNoManifest is returned by Verify when the bucket holds no manifest.
	ErrNoManifest = errors.New("s3publish: no manifest in the bucket")
	// ErrHistory wraps the failure to write or read the history copy of a manifest. When Publish or Rollback returns
	// it after the manifest was written, the manifest is live and complete; repeat the command, which writes the
	// missing copy before anything else.
	ErrHistory = errors.New("s3publish: the history copy of the manifest could not be written")
	// ErrHistoryConflict is returned when the history copy of a generation exists with other bytes than the manifest
	// of that generation. History copies are write-once and never overwritten.
	ErrHistoryConflict = errors.New("s3publish: the history copy of a generation holds other content")
	// ErrSignature wraps the failure to read or write a signature document (Config.Signer is set). It has two stages.
	// When it comes from the signature of the manifest about to be written, it is returned before the manifest is
	// written, so the live manifest is unchanged (Result.Written is false); when that manifest is already live (a
	// publication with no change), repeating the command writes it. When it comes from the signature of the history
	// copy of a manifest that was just written, the live manifest is already committed, Result.Written is true and
	// the error also matches ErrHistory; repeat the command to write the missing signature. Publish, Rollback and
	// Promote can all return it at either stage, so check Result.Written to learn whether the manifest changed.
	ErrSignature = errors.New("s3publish: the signature document could not be written")
	// ErrUnverified is returned by Rollback and Promote when Config.Signer is set and the manifest they would copy
	// objects from (the history copy, or the live manifest of the source channel) has no valid signature by a key the
	// publisher trusts (its own, and Config.TrustedKeys). Nothing is written. The publisher signs only bytes it
	// produced or verified; RollbackRequest.SignUnverified and PromoteRequest.SignUnverified override this for
	// content an operator inspected.
	ErrUnverified = errors.New("s3publish: the source manifest has no valid signature by a trusted key")
	// ErrNoHistory is returned by Rollback when the bucket holds no history copy of the requested generation.
	ErrNoHistory = errors.New("s3publish: no history copy of that generation")
	// ErrHistoryCorrupt is returned by Rollback when the history copy cannot be read, is invalid, or is not the
	// manifest of the requested generation and channel.
	ErrHistoryCorrupt = errors.New("s3publish: the history copy is not usable")
	// ErrNoSource is returned by Promote when the source channel has no manifest in the bucket.
	ErrNoSource = errors.New("s3publish: the source channel has no manifest")
	// ErrNoTarget is returned by Promote when the target channel has no manifest and the request does not allow
	// creating it (PromoteRequest.CreateTarget).
	ErrNoTarget = errors.New("s3publish: the target channel has no manifest")
	// ErrObjectMissing is returned by Rollback when an object that the target generation lists no longer exists
	// (for example removed by a retention rule), so the generation cannot be restored.
	ErrObjectMissing = errors.New("s3publish: an object of the generation no longer exists")
)

// OperationError is a failed S3 call that is not a conflict: a transport failure, a throttle, an access error.
// The call is safe to repeat after it.
type OperationError struct {
	// Err is the error of the client.
	Err error
	// Operation is GetObject, HeadObject or PutObject.
	Operation string
	// Key is the object key.
	Key string
}

// Error implements error.
func (e *OperationError) Error() string {
	text := fmt.Sprintf("s3publish: %s %s: %v", e.Operation, e.Key, e.Err)

	if (e.Operation == opGet || e.Operation == opHead) && isDenied(e.Err) {
		text += " (S3 also answers 403 for a key that does not exist when the identity lacks s3:ListBucket on the bucket)"
	}

	return text
}

// Unwrap returns the error of the client.
func (e *OperationError) Unwrap() error { return e.Err }
