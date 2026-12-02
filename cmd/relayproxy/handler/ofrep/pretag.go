package ofrep

import (
	"bytes"
	jsonv2 "encoding/json/v2"
	"fmt"
	"net/http"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api/middleware"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/helper"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// Answering a bulk evaluation without evaluating it.
//
// The tag of a bulk answer is the one of [middleware.BodyTag]: the length and the SHA-1 of the body. It is known only
// once the body exists, so a request that holds it used to be answered 304 after the evaluation of every flag. A bulk
// answer is a function of: the flag set (its flags, its segments, its enrichment), the evaluation context of the
// request, the list of flags and, when the relay advertises its event stream, the API key that the URL of the entry
// carries. When every flag that the request evaluates has an answer that depends on nothing else (see
// [service.EvaluationTagger]), these inputs decide the body, so their hash decides its tag: the controller keeps the
// tag of each answer it sent by the hash of its inputs (see [tagMemo]), and a request that holds the tag of the hash
// is answered 304 with no flag evaluated. The tags that clients get, and the bodies, are the ones they always got: the
// memo only skips the evaluation.
//
// An input that reaches the body and not the hash would make the memo give the tag of another body: [bulkKey] lists
// the inputs, and a test of the key changes each of them.

// preTagScheme is part of the key: a change of what the body looks like for the same inputs (a field, a metadata key)
// must change it, so that no memo entry of the code before the change is trusted. The memo lives in the memory of the
// process, so a restart does the same.
const preTagScheme = "bulk-v1"

// bulkKey returns the key of the memo for a bulk request, and whether the request has one: every flag it evaluates is
// pre-taggable, and every value of its context is a JSON value (the memo is not used otherwise).
func (h *EvaluateCtrl) bulkKey(
	r *http.Request, flagset service.FlagSet, reqCtx map[string]any, flagList []string,
) (tagHash, bool) {
	if h.memo == nil {
		return tagHash{}, false
	}

	tagger := flagset.Capabilities().Tagger
	if tagger == nil {
		return tagHash{}, false
	}

	identity, taggable := tagger.EvaluationIdentity(flagList)
	if !taggable {
		return tagHash{}, false
	}

	ctxHash, ok := h.memo.seed.hashValue(reqCtx)
	if !ok {
		return tagHash{}, false
	}

	sum := h.memo.seed.newTagHash(tagScheme)
	sum.str(preTagScheme)

	// the eventStreams entry: when it is advertised its URL carries the API key of the caller, so two keys of one flag
	// set have two bodies. The key only goes into the hash, the memo does not keep it. The setting of the controller
	// (the metadata keys, the base URL and the delay of the stream) is the same for every request of a memo: it is
	// not part of the key.
	if h.eventStream.IsEnabled() {
		sum.str(helper.APIKey(r))
	}

	sum.str(identity.Name)
	sum.str(identity.State)
	sum.word(identity.Content)
	sum.word(identity.Enrichment)
	sum.count(identity.Flags)

	sum.sub(ctxHash)

	sum.count(len(flagList))

	for _, key := range flagList {
		sum.str(key)
	}

	return sum, true
}

// answerNotModified answers 304 when the request carries the tag that the memo holds for the key, and reports it.
func (h *EvaluateCtrl) answerNotModified(w http.ResponseWriter, r *http.Request, key tagHash) bool {
	held := r.Header.Values("If-None-Match")
	if len(held) == 0 {
		return false
	}

	tag, found := h.memo.get(key)
	if !found || !middleware.ETagMatchesAny(held, tag) {
		return false
	}

	w.Header().Set("ETag", tag)
	w.WriteHeader(http.StatusNotModified)

	return true
}

// maxPooledBody is the largest buffer that goes back to the pool of the controller: a larger one is left to the
// collector, so what the relay keeps between requests is bounded.
const maxPooledBody = 1 << 20

// writeTagged sends the answer with its ETag, the one of its body, and a 304 when the request holds it. The tag is a
// hash of the body (a client keeps its cache when a change leaves the answer as it was), so the body is complete before
// the header that carries the tag is sent: it is encoded once into a pooled buffer, tagged, and written with one call,
// with no buffer of its own for the response and no second copy. When remember is set the tag is kept for the inputs of
// the answer (see [tagMemo]).
func (h *EvaluateCtrl) writeTagged(
	w http.ResponseWriter,
	r *http.Request,
	key tagHash,
	remember bool,
	response *model.OFREPBulkEvaluateSuccessResponse,
) error {
	buf, _ := h.bodies.Get().(*bytes.Buffer)
	buf.Reset()

	defer func() {
		if buf.Cap() <= maxPooledBody {
			h.bodies.Put(buf)
		}
	}()

	err := jsonv2.MarshalWrite(buf, response, jsonkit.Wire())
	if err != nil {
		return fmt.Errorf("writing the OFREP response: encoding the JSON response: %w", err)
	}

	buf.WriteByte('\n')

	tag := middleware.BodyTag(buf.Bytes())
	if remember {
		h.memo.put(key, tag)
	}

	header := w.Header()
	header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
	header.Set("ETag", tag)

	if middleware.ETagMatchesAny(r.Header.Values("If-None-Match"), tag) {
		w.WriteHeader(http.StatusNotModified)

		return nil
	}

	w.WriteHeader(http.StatusOK)

	_, err = w.Write(buf.Bytes())
	if err != nil {
		return fmt.Errorf("writing the OFREP response: %w", err)
	}

	return nil
}
