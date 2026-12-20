package helper

import (
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const (
	// emptyTargetingKeyDetails is the text of an evaluation that needs a targeting key and got none (the text of the
	// engine, pinned by the fixtures of the protocol).
	emptyTargetingKeyDetails = "Error: Empty targeting key"
	// emptyBucketingKeyDetails is the same for a bucketing key whose value is empty.
	emptyBucketingKeyDetails = "Error: Empty bucketing key"
)

// EvaluationErrorDetails is the errorDetails that an answer of a flag evaluation carries, for every route that answers
// the state of an evaluation (bulk OFREP, the legacy evaluation, all flags). With the errors exposed (the debug level)
// the details are the text of the engine. Otherwise no text of the engine reaches the caller, since it can name the
// configuration of the flag (the path of a bucketing key, a variation, a rule, a segment): a missing targeting key
// keeps the fixed text of the protocol (the one an ordinary empty targeting key has), a missing details stays
// missing, and every other code gets the fixed text of the single evaluation.
func EvaluationErrorDetails(expose bool, code, details, flagKey string) string {
	if expose || details == "" {
		return details
	}

	if code == flagdef.ErrorCodeTargetingKeyMissing {
		if details == emptyBucketingKeyDetails {
			return details
		}

		return emptyTargetingKeyDetails
	}

	return "Error while evaluating the flag: " + flagKey
}
