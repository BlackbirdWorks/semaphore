package flagruntime

import (
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"slices"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// fullConfigTag is the configuration tag of the answer that lists every flag of a flag set, and the hash of the
// shown enrichment it was made for.
type fullConfigTag struct {
	enrichment uint64
	sum        uint64
}

// fullConfigBody is the body of the configuration answer that lists every flag of a flag set, with the number of flags
// in it, and the enrichment it was made for. It is shared by every request and READ-ONLY.
type fullConfigBody struct {
	enrichment *enrichment
	body       []byte
	count      int
}

// configEncoding is the stored encoding of the flags of the configuration answer: for each flag the member of the
// JSON object, `"key":{...}`, as the endpoint writes it (the flag with its default of trackEvents, and the segments
// its rules use). It is immutable once made.
type configEncoding struct {
	err     error
	members map[string][]byte
}

// segmentsSuffix is what the configuration answer adds at the end of a flag that uses segments.
type segmentsSuffix struct {
	Segments                 []string `json:"segments"`
	RequiresServerEvaluation bool     `json:"requiresServerEvaluation"`
}

// errNotAnObject is the failure of a flag that does not encode as a JSON object, so it cannot take segments.
var errNotAnObject = errors.New("the flag is not encoded as a JSON object")

const (
	emptyObjectLen = len("{}")
	flagsOpen      = `{"flags":{`
	enrichmentKey  = `,"evaluationContextEnrichment":`
)

// configEncoding returns the encoding of the flags of the flag set, made by the first call: each flag is encoded
// once, and every configuration answer of the flag set is assembled from the pieces.
func (f *FlagSet) configEncoding() *configEncoding {
	f.configOnce.Do(func() { f.config = f.encodeConfig() })

	return f.config
}

func (f *FlagSet) encodeConfig() *configEncoding {
	members := make(map[string][]byte, len(f.Flags))

	for key, flag := range f.Flags {
		member, err := f.encodeConfigMember(key, flag)
		if err != nil {
			return &configEncoding{err: err}
		}

		members[key] = member
	}

	return &configEncoding{members: members}
}

// encodeConfigMember encodes one flag as the configuration answer shows it: a flag that does not say whether it tracks
// events tracks them, and a flag that uses segments names them and says whether it needs the server.
func (f *FlagSet) encodeConfigMember(key string, flag *flagdef.InternalFlag) ([]byte, error) {
	shown := flag.WithDefaultTracking()

	names, requires := f.SegmentUse(key)

	switch wide := f.WideNumberRefusal(key); {
	case len(names) > 0:
		shown = flag.ServedRefused(f.SegmentKind(key))
	case wide != "":
		shown = flag.WithDefaultTracking().RefusedInProcess(wide)
	}

	keyJSON, err := jsonv2.Marshal(key, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("encoding the flag key %q: %w", key, err)
	}

	data, err := jsonv2.Marshal(shown, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("encoding the flag %q: %w", key, err)
	}

	if len(names) > 0 {
		extra, extraErr := jsonv2.Marshal(
			segmentsSuffix{Segments: names, RequiresServerEvaluation: requires},
			jsonkit.Wire(),
		)
		if extraErr != nil {
			return nil, fmt.Errorf("encoding the segments of the flag %q: %w", key, extraErr)
		}

		if len(data) < emptyObjectLen || data[0] != '{' || data[len(data)-1] != '}' {
			return nil, fmt.Errorf("%w: %s", errNotAnObject, data)
		}

		separator := []byte(nil)
		if len(data) > emptyObjectLen {
			separator = []byte{','}
		}

		data = slices.Concat(data[:len(data)-1], separator, extra[1:])
	}

	return slices.Concat(keyJSON, []byte{':'}, data), nil
}

// ConfigBody returns the body of the configuration answer for the flags of keys (every flag when empty; a name the
// flag set does not hold is left out), the same bytes the endpoint encodes from the flags, and the number of flags in
// it. The flags are not encoded again: each was encoded once for the flag set, and the body is assembled from those
// pieces and the encoding of the shown enrichment, made once with the evaluator. The body that lists every flag is made
// once for the flag set and the enrichment: the slice is shared and READ-ONLY, the caller writes it and never
// changes it; the body of a list of keys is a new slice. It reports false when the pieces could not be made (a flag or
// the enrichment has no JSON form): the caller then encodes the answer itself.
func (e *Evaluator) ConfigBody(set *FlagSet, keys []string) ([]byte, int, bool) {
	if set == nil {
		return nil, 0, false
	}

	enr := e.enrichmentFor(set)
	if !enr.configuredEncodable {
		return nil, 0, false
	}

	enc := set.configEncoding()
	if enc.err != nil {
		return nil, 0, false
	}

	if len(keys) == 0 {
		if known := set.fullBody.Load(); known != nil && known.enrichment == enr {
			return known.body, known.count, true
		}

		body, count := assembleConfigBody(enc, enr, set.sortedKeys())
		set.fullBody.Store(&fullConfigBody{enrichment: enr, body: body, count: count})

		return body, count, true
	}

	body, count := assembleConfigBody(enc, enr, sortedUnique(keys))

	return body, count, true
}

// assembleConfigBody is the body of the configuration answer for the keys, each once and in ascending order, from the
// stored encodings of the flags and the shown enrichment, and the number of flags in it.
func assembleConfigBody(enc *configEncoding, enr *enrichment, list []string) ([]byte, int) {
	size := len(flagsOpen) + len("}}\n")
	if len(enr.configuredJSON) > 0 {
		size += len(enrichmentKey) + len(enr.configuredJSON)
	}

	for _, key := range list {
		if member, found := enc.members[key]; found {
			size += len(member) + 1
		}
	}

	body := make([]byte, 0, size)
	body = append(body, flagsOpen...)
	count := 0

	for _, key := range list {
		member, found := enc.members[key]
		if !found {
			continue
		}

		if count > 0 {
			body = append(body, ',')
		}

		body = append(body, member...)
		count++
	}

	body = append(body, '}')

	if len(enr.configuredJSON) > 0 {
		body = append(body, enrichmentKey...)
		body = append(body, enr.configuredJSON...)
	}

	return append(body, "}\n"...), count
}
