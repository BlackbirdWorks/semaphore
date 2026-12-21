package flagruntime

import (
	"bytes"
	jsonv2 "encoding/json/v2"
	"fmt"
	"hash/fnv"
	"maps"
	"slices"
	"strconv"
	"sync"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// configTagScheme is part of every configuration tag: a change of what the body looks like for the same flags must
// change it.
const configTagScheme = "config-v2"

// configRefusedForm marks, in the tag, a flag that the configuration answer serves in its refused form. The tag hashes
// the content of the flags (not the served bytes, which are built later and once per flag set), so every change of the
// served form of a flag needs its own marker here or a new scheme above.
const configRefusedForm = "in-process-refused-v3"

// configInlinedForm marks, in the tag, a flag that the configuration answer serves with the members of its segments
// written in its rules.
const configInlinedForm = "in-process-inlined-v1"

// FlagChange is the answer of the flag change endpoint: a hash of the flag set and one of every flag.
type FlagChange struct {
	// Flags are the hashes of the flags by key. The map is shared by every call on the same flag set: it is
	// READ-ONLY.
	Flags map[string]uint32 `json:"flags"`
	// Hash is the hash of the whole flag set.
	Hash uint32 `json:"hash"`
}

// changeMemo is the memoized answer of [FlagSet.Change], error included.
type changeMemo struct {
	err error
	// sums is the 64-bit hash of each flag (and of the segments it uses): the key of the answer of a bulk evaluation of a
	// list of flags is made from them.
	sums map[string]uint64
	// plain is the 64-bit hash of the encoding of each flag alone: the configuration endpoint encodes the flag and not
	// the members of its segments, so its tag does not follow them.
	plain map[string]uint64
	// tag is the tag of the body of the flag change answer, made by the first call of ChangeTag.
	tag    changeTag
	change FlagChange
	// body is the body of the flag change answer, made by the first call of ChangeBody or ChangeTag.
	body     changeBody
	bodyOnce sync.Once
	tagOnce  sync.Once
}

// changeBody is the memoized body of the flag change answer: the document and its final newline. It is written once
// and never changed, so every request can send it.
type changeBody struct {
	err  error
	data []byte
}

// changeTag is the memoized tag of the body of the flag change answer.
type changeTag struct {
	err error
	tag string
}

// Configuration returns the flags of the flag set as the flag configuration endpoint lists them. A name in keys that
// the flag set does not hold is left out; with no keys every flag is returned. The map is new for each call, never
// nil, and the caller may change it; the flags in it are the flags of the flag set itself, shared with every other
// flag set that lists the same object and with the next generation, and are READ-ONLY: encode them, do not change
// them. A caller that must change a flag takes a copy with its DeepCopy method.
func (f *FlagSet) Configuration(keys []string) map[string]flagdef.Flag {
	if f == nil {
		return map[string]flagdef.Flag{}
	}

	if len(keys) == 0 {
		out := make(map[string]flagdef.Flag, len(f.Flags))
		for key, flag := range f.Flags {
			out[key] = flag
		}

		return out
	}

	out := make(map[string]flagdef.Flag, len(keys))

	for _, key := range keys {
		if flag, ok := f.Flags[key]; ok {
			out[key] = flag
		}
	}

	return out
}

// Change returns the flag change answer: the hashes are those of the JSON encoding of the flags, byte for byte as
// the version 1 endpoint computes them. A flag set is immutable, so the answer is computed once, by the first
// call (each flag is encoded once), and every later call returns the same value without allocating; the map of
// the answer is shared and READ-ONLY. A flag set that a later generation carries over by pointer keeps its memo; a
// rebuilt one computes its own. A nil flag set has the hash of the empty set.
func (f *FlagSet) Change() (FlagChange, error) {
	if f == nil {
		memo := computeChange(nil, nil)

		return memo.change, memo.err
	}

	memo := f.changeMemo()

	return memo.change, memo.err
}

// changeMemo returns the memo of the flag set, computed by the first call.
func (f *FlagSet) changeMemo() *changeMemo {
	f.changeOnce.Do(func() { f.change = computeChange(f.Flags, f.flagSigs) })

	return f.change
}

// computeChange encodes every flag once and hashes the encoding of each flag and of the whole table. The table is
// the JSON object that [json.Marshal] writes for the map: the keys sorted, each followed by the encoding of its flag.
func computeChange(flags map[string]*flagdef.InternalFlag, sigs map[string]uint64) *changeMemo {
	keys := slices.Sorted(maps.Keys(flags))

	var (
		// the table is hashed as it is written: no buffer holds the whole document
		table    = fnv.New32a()
		flagSum  = fnv.New32a()
		flagSum2 = fnv.New64a()
		flagBuf  bytes.Buffer
		keyBuf   bytes.Buffer
		scratch  []byte
		hashes   = make(map[string]uint32, len(keys))
		sums     = make(map[string]uint64, len(keys))
		plain    = make(map[string]uint64, len(keys))
	)

	_, _ = table.Write([]byte{'{'})

	for idx, key := range keys {
		flagBuf.Reset()
		keyBuf.Reset()

		err := jsonv2.MarshalWrite(&flagBuf, flags[key], jsonkit.Wire())
		if err != nil {
			return &changeMemo{err: fmt.Errorf("encoding the flag %q: %w", key, err)}
		}

		err = jsonv2.MarshalWrite(&keyBuf, key, jsonkit.Wire())
		if err != nil {
			return &changeMemo{err: fmt.Errorf("encoding the flag key %q: %w", key, err)}
		}

		flagJSON := flagBuf.Bytes()

		if idx > 0 {
			_, _ = table.Write([]byte{','})
		}

		_, _ = table.Write(keyBuf.Bytes())
		_, _ = table.Write([]byte{':'})
		_, _ = table.Write(flagJSON)

		flagSum.Reset()
		flagSum2.Reset()

		_, _ = flagSum.Write(flagJSON)
		_, _ = flagSum2.Write(flagJSON)

		hashes[key] = flagSum.Sum32()
		sums[key] = flagSum2.Sum64()
		plain[key] = sums[key]

		if sig, ok := sigs[key]; ok {
			// the flag uses segments: its hash changes with the members of those segments
			scratch = strconv.AppendUint(append(scratch[:0], '#'), sig, hexBase)
			_, _ = flagSum.Write(scratch)
			hashes[key] = flagSum.Sum32()
			sums[key] = mixUint(sums[key], sig)
		}
	}

	_, _ = table.Write([]byte{'}'})

	if len(sigs) > 0 {
		scratch = strconv.AppendUint(append(scratch[:0], '#'), sigsHash(sigs), hexBase)
		_, _ = table.Write(scratch)
	}

	change := FlagChange{Hash: table.Sum32(), Flags: hashes}

	return &changeMemo{change: change, sums: sums, plain: plain}
}

// ChangeBody returns the body that the flag change endpoint sends for this flag set: the JSON document
// `{"flags":{...},"hash":n}` and its final newline, byte for byte what the endpoint encodes for [FlagSet.Change]. The
// flag set is immutable, so the document is encoded once, by the first call, and every later call returns the same
// bytes without allocating. The slice is shared and READ-ONLY: write it, never change it. A flag set that a later
// generation carries over by pointer keeps its body, which lives and dies with the flag set (about 30 bytes per flag
// plus the length of its key). The error is the one of [FlagSet.Change]; a nil flag set has no body.
func (f *FlagSet) ChangeBody() ([]byte, error) {
	if f == nil {
		return nil, nil
	}

	memo := f.changeMemo()

	memo.bodyOnce.Do(func() {
		if memo.err != nil {
			memo.body = changeBody{err: memo.err}

			return
		}

		body, err := jsonv2.Marshal(memo.change, jsonkit.Wire())
		if err != nil {
			memo.body = changeBody{err: fmt.Errorf("encoding the flag change: %w", err)}

			return
		}

		memo.body = changeBody{data: append(body, '\n')}
	})

	return memo.body.data, memo.body.err
}

// ChangeTag returns the tag of the body that the flag change endpoint sends for this flag set: tagOf of the bytes of
// [FlagSet.ChangeBody]. The flag set is immutable, so the document is tagged once, by the first call, and every later
// call returns the same string without allocating; every caller passes the same tagOf. A flag set that a later
// generation carries over by pointer keeps its tag. The error is the one of [FlagSet.Change]; a nil flag set has no
// tag.
func (f *FlagSet) ChangeTag(tagOf func(body []byte) string) (string, error) {
	if f == nil {
		return "", nil
	}

	memo := f.changeMemo()

	memo.tagOnce.Do(func() {
		body, err := f.ChangeBody()
		if err != nil {
			memo.tag = changeTag{err: err}

			return
		}

		memo.tag = changeTag{tag: tagOf(body)}
	})

	return memo.tag.tag, memo.tag.err
}

// ConfigTag returns what the configuration endpoint answer is made of, as a 64-bit hash, and whether it is known: the
// flags it lists (every flag of the flag set when keys is empty, else the ones of keys that the flag set holds), each
// with its own encoding and the segments its rules use, and the enrichment that the body shows (the configured one,
// without the environment that the evaluations add: it is not in the body). Two flag sets (on two
// replicas, before and after a restart) with the same result give the same body for the same keys. It does not follow
// what the body does not hold: the members of a segment, the other flags of the set, the name and the state. It does
// not allocate, and costs the number of flags it lists.
//
// The hash is 64-bit FNV-1a, not a collision-resistant one (the old tag was SHA-1 of the body): it guards against a
// stale answer after an honest change, not against someone who writes flag content, who already decides the body. A
// crafted collision only lets that writer keep a client on an older configuration.
func (e *Evaluator) ConfigTag(set *FlagSet, keys []string) (uint64, bool) {
	if set == nil {
		return 0, false
	}

	enr := e.enrichmentFor(set)
	if !enr.configuredHashable {
		return 0, false
	}

	memo := set.changeMemo()
	if memo.err != nil {
		return 0, false
	}

	sum := mixUint(mixString(fnvOffset, configTagScheme), enr.configuredID)

	if len(keys) == 0 {
		// the answer that lists every flag: the hash of its flags is made once per flag set and enrichment
		if known := set.fullTag.Load(); known != nil && known.enrichment == enr.configuredID {
			return known.sum, true
		}

		for _, key := range set.sortedKeys() {
			sum = set.mixConfigFlag(sum, memo, key)
		}

		set.fullTag.Store(&fullConfigTag{enrichment: enr.configuredID, sum: sum})

		return sum, true
	}

	for _, key := range keys {
		sum = set.mixConfigFlag(sum, memo, key)
	}

	return sum, true
}

// mixConfigFlag mixes a flag of the configuration answer into the hash; a key the flag set does not hold is not in the
// answer, so it adds nothing.
func (f *FlagSet) mixConfigFlag(sum uint64, memo *changeMemo, key string) uint64 {
	plain, found := memo.plain[key]
	if !found {
		return sum
	}

	sum = mixUint(mixString(sum, key), plain)

	use := f.uses[key]

	if use.wide != "" {
		// the body shows the flag refused for a number a 32-bit client reads wrongly: the reason is what it shows
		sum = mixString(mixString(sum, configRefusedForm), use.wide)
	}

	if len(use.names) > 0 {
		sum = f.mixSegmentConfig(sum, key, &use)
	}

	for _, name := range use.names {
		sum = mixString(sum, name)
	}

	if use.dynamic || use.unresolved {
		sum = mixUint(sum, 1)
	}

	return mixUint(sum, uint64(len(use.names)))
}

// mixSegmentConfig mixes the in-process form (inlined or refused) of a flag that uses segments into the config tag.
func (f *FlagSet) mixSegmentConfig(sum uint64, key string, use *segUse) uint64 {
	var (
		inlined *flagdef.InternalFlag
		refusal string
	)

	if use.staticRefusal != "" {
		refusal = use.staticRefusal
	} else {
		out := f.inlineOutcomeOf(key)
		inlined, refusal = out.inlined, out.refusal
	}

	if inlined != nil {
		// the body shows the flag with the members of its segments in its rules: it follows them (the signature of the
		// flag holds their hashes)
		return mixUint(mixString(sum, configInlinedForm), f.flagSigs[key])
	}

	// the body shows such a flag in its refused form (see [flagdef.InternalFlag.RefusedInProcess]), not the
	// plain one that the hash above stands for: a tag made before the refusal existed must not match
	// the kind of the segments picks the reason text of that form: a change of kind changes the body
	sum = mixUint(mixString(sum, configRefusedForm), uint64(use.kind))

	if refusal != use.kind.Refusal() {
		sum = mixString(sum, refusal) // a segment above a bound: the reason says which and by how much
	}

	return sum
}
