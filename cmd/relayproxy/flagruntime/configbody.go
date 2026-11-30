package flagruntime

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// fullConfigTag is the configuration tag of the answer that lists every flag of a flag set, and the hash of the
// shown enrichment it was made for.
type fullConfigTag struct {
	enrichment uint64
	sum        uint64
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
	shown := flag
	if flag.TrackEvents == nil {
		tracked := *flag
		tracked.TrackEvents = new(true)
		shown = &tracked
	}

	keyJSON, err := json.Marshal(key)
	if err != nil {
		return nil, fmt.Errorf("encoding the flag key %q: %w", key, err)
	}

	data, err := json.Marshal(shown)
	if err != nil {
		return nil, fmt.Errorf("encoding the flag %q: %w", key, err)
	}

	names, requires := f.SegmentUse(key)
	if len(names) > 0 {
		extra, extraErr := json.Marshal(segmentsSuffix{Segments: names, RequiresServerEvaluation: requires})
		if extraErr != nil {
			return nil, fmt.Errorf("encoding the segments of the flag %q: %w", key, extraErr)
		}

		if len(data) < emptyObjectLen || data[0] != '{' || data[len(data)-1] != '}' {
			return nil, fmt.Errorf("%w: %s", errNotAnObject, data)
		}

		joined := make([]byte, 0, len(data)+len(extra))
		joined = append(joined, data[:len(data)-1]...)

		if len(data) > emptyObjectLen {
			joined = append(joined, ',')
		}

		joined = append(joined, extra[1:]...)
		data = joined
	}

	member := make([]byte, 0, len(keyJSON)+1+len(data))
	member = append(member, keyJSON...)
	member = append(member, ':')

	return append(member, data...), nil
}

// ConfigBody returns the body of the configuration answer for the flags of keys (every flag when empty; a name the
// flag set does not hold is left out), the same bytes the endpoint encodes from the flags, and the number of flags in
// it. The flags are not encoded again: each was encoded once for the flag set, and the body is assembled from those
// pieces and the encoding of the shown enrichment, made once with the evaluator. The slice is new for each call and
// the caller owns it. It reports false when the pieces could not be made (a flag or the enrichment has no JSON
// form): the caller then encodes the answer itself.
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

	list := set.sortedKeys()
	if len(keys) > 0 {
		list = sortedUnique(keys)
	}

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

	return append(body, "}\n"...), count, true
}
