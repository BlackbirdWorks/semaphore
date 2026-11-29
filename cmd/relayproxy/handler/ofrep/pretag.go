package ofrep

import (
	"net/http"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api/middleware"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/helper"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
)

// The pre-evaluation tag of a bulk evaluation.
//
// A bulk answer is a function of: the flag set (its flags, its segments, its enrichment), the evaluation context of the
// request, the list of flags, the eventStreams entry (the relay setting, and the API key that its URL carries) and the
// metadata setting of the controller. When every flag that the request evaluates has an answer that depends on nothing
// else (see [service.EvaluationTagger]), the tag is a hash of exactly these inputs, so the request that carries it is
// answered with a 304 before any flag is evaluated. The tag is not the one of the ETag middleware (the length and the
// SHA-1 of the body): its first characters are [preTagScheme], which that tag never has, so a tag of one scheme never
// matches a tag of the other.
//
// A change of what the body looks like for the same inputs (a field, a metadata key) must change [preTagScheme].
const preTagScheme = "pt1"

// bulkTag returns the pre-evaluation tag of a bulk request whose flags are all pre-taggable, strong and quoted, and
// whether it could be made: a context value that is not a JSON value has no hash, and the request is then answered as
// it always was, with the tag of the body.
func (h *EvaluateCtrl) bulkTag(
	r *http.Request, id *service.EvaluationIdentity, reqCtx map[string]any, flagList []string,
) (string, bool) {
	ctxHash, ok := hashValue(reqCtx)
	if !ok {
		return "", false
	}

	sum := newTagHash(tagScheme)
	sum.str(preTagScheme)
	sum.flag(h.legacyMetadataOnly)

	// the eventStreams entry: when it is advertised its URL carries the API key of the caller, so two keys of one flag
	// set have two bodies. The key only goes into the hash, the tag does not give it back.
	sum.flag(h.eventStream.IsEnabled())

	if h.eventStream.IsEnabled() {
		sum.str(h.eventStream.baseURL)
		sum.word(uint64(h.eventStream.inactivityDelaySec)) //nolint:gosec // the delay is not negative, see NewEventStream
		sum.str(helper.APIKey(r))
	}

	sum.str(id.Name)
	sum.str(id.State)
	sum.word(id.Content)
	sum.word(id.Enrichment)
	sum.word(uint64(id.Flags)) //nolint:gosec // a length is not negative

	sum.sub(ctxHash)

	sum.word(uint64(len(flagList))) //nolint:gosec // a length is not negative

	for _, key := range flagList {
		sum.str(key)
	}

	return `"` + preTagScheme + "-" + sum.hex() + `"`, true
}

// answerNotModified answers 304 when the request carries the tag in If-None-Match, and reports it.
func answerNotModified(w http.ResponseWriter, r *http.Request, tag string) bool {
	if !middleware.ETagMatchesAny(r.Header.Values("If-None-Match"), tag) {
		return false
	}

	w.Header().Set("ETag", tag)
	w.WriteHeader(http.StatusNotModified)

	return true
}
