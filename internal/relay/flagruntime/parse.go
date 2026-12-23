package flagruntime

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"fmt"
	"maps"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// MaxUnknownFieldPaths is the maximum number of unknown field paths kept per document in status.
const MaxUnknownFieldPaths = 10

// MaxUnknownFieldPathBytes is the maximum byte length kept for each unknown field path.
const MaxUnknownFieldPathBytes = 128

// parseConfig carries per-build options into flag parsing.
type parseConfig struct {
	maxSteps  int
	inProcess bool
}

// parsedFlags is the result of parsing one flags object. It is cached by checksum and never changed.
type parsedFlags struct {
	err    error
	valid  map[string]*flagdef.InternalFlag
	hashes map[string]uint64
	refs   map[string][]string // the names of the segments that a flag uses, only for the flags that use some
	wide   map[string]string   // wide-number refusal reasons, only for the flags that hold one
	// sources is what a later build needs to take a flag over unread: by flag name, only for a file that was read as a
	// tree (see [parseTree]); nil for the other formats.
	sources       map[string]flagSource
	rejected      []rejection
	unknownFields []string
	unknownCount  int
	// checksReused is the number of flags whose format check was made by the validation of the file, on the tree that
	// was handed over, and not again by the build.
	checksReused int
	// reused is the number of flags taken over from the previous generation without being decoded or validated.
	reused int
	// treeTaken says that the object was read from the tree that its caller handed over, not parsed from its bytes.
	treeTaken bool
	// inProcess records whether wide-number refusal scans ran while parsing this object.
	inProcess bool
}

// flagSource ties a flag to the text it was read from, so that the next build can tell that the text did not change.
// It is held by the generation and never changed.
type flagSource struct {
	// unknown and steps are the result of the format check of the flag, when checked.
	unknown []string
	steps   int
	// digest is the digest of the flag's node tree.
	digest [sha256.Size]byte
	// valid says the flag was accepted and its hash is the one of its content: the definition, hash and segment
	// references the generation holds for the name are the ones of this text.
	valid   bool
	checked bool
}

type rejection struct {
	flag   string
	reason string
}

// parsedDoc is the result of decoding one flag-set document. It is cached by checksum and never changed.
type parsedDoc struct {
	err            error
	doc            *flagspec.FlagSetFile
	publicChecksum string
	unknownFields  []string
	unknownCount   int
}

// tables is the effective flag table of a source object.
type tables struct {
	flags    map[string]*flagdef.InternalFlag
	hashes   map[string]uint64
	enc      encodings
	refs     map[string][]string
	wide     map[string]string
	rejected []FlagRejection
	encoded  int // the number of variation values that were encoded to build the table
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

		_, _ = builder.WriteRune(r)
	}

	return builder.String()
}

// parseFlags decodes a flags object with the engine parser and validates every flag with the shared service.
//
// prev is the state of the same object in the running generation, or nil. A YAML file (that is not JSON text) or an
// explicit JSON file is read once into a tree; a flag whose text equals the one of the same name in prev is taken from
// prev as it is (see [parseTree]).
func parseFlags(ctx context.Context, svc *flagdef.Service, obj *Object, prev *objState, cfg parseConfig) *parsedFlags {
	if (yamlFormat(obj.Format) && !jsonkit.Valid(obj.Bytes)) || strings.EqualFold(obj.Format, flagspec.FormatJSON) {
		return parseTree(ctx, svc, obj, prev, cfg)
	}

	return parseRaw(ctx, svc, obj, cfg)
}

func parseRaw(ctx context.Context, svc *flagdef.Service, obj *Object, cfg parseConfig) *parsedFlags {
	sum := obj.checksum()

	// the parser of the engine, as the version 1 relay calls it: nothing is decoded or rewritten here
	// a TOML file that the validation decoded is not decoded again: it hands the decode over (see [DecodedFlags])
	var raw map[string]dto.DTO
	if strings.EqualFold(obj.Format, flagspec.FormatTOML) {
		raw = obj.Decoded.take()
	}

	if raw == nil {
		var err error

		raw, err = dto.ConvertToFlagStruct(obj.Bytes, obj.Format)
		if err != nil {
			return &parsedFlags{err: fmt.Errorf("%w: %w", ErrDecode, err)}
		}
	}

	names := slices.Sorted(maps.Keys(raw))

	out := &parsedFlags{
		valid:     make(map[string]*flagdef.InternalFlag, len(raw)),
		hashes:    make(map[string]uint64, len(raw)),
		refs:      map[string][]string{},
		inProcess: cfg.inProcess,
	}

	if obj.Format != flagspec.FormatTOML {
		info, taken := unknownFieldsOf(obj, cfg.maxSteps)
		if len(info.UnknownFields) > 0 {
			out.unknownCount = len(info.UnknownFields)
			out.unknownFields = CapUnknownFieldPaths(info.UnknownFields)
		}

		out.treeTaken = taken
	} else if keys := dto.UnknownSpanKeys(obj.Bytes); len(keys) > 0 {
		// the TOML reader reports no unknown field: the one block whose misspelled key loses a header is walked for
		out.unknownCount = len(keys)
		out.unknownFields = CapUnknownFieldPaths(keys)
	}

	for _, name := range names {
		def := raw[name]
		converted := def.Convert()

		verr := converted.IsValidContext(ctx, svc)
		if verr != nil {
			out.rejected = append(out.rejected, rejection{flag: name, reason: verr.Error()})

			continue
		}

		out.valid[name] = &converted
		out.hashes[name], _ = contentHash(&converted, sum, name)

		if used := converted.SegmentNames(svc); len(used) > 0 {
			out.refs[name] = used
		}

		if cfg.inProcess {
			if reason := converted.WideNumberRefusal(); reason != "" {
				out.setWide(name, reason)
			}
		}
	}

	return out
}

// unknownFieldsOf reads the unknown fields of a flags object that is read by the engine parser: from the tree that the
// caller handed over with the object when it is the first to claim it, else from the bytes. taken says which. A text
// that cannot be read reports none, as the engine parser reports its error.
func unknownFieldsOf(obj *Object, maxSteps int) (flagspec.DecodeInfo, bool) {
	if obj.Tree != nil && obj.Tree.Take() {
		info, err := obj.Tree.UnknownFields()

		obj.Tree.Release()

		if err != nil {
			return flagspec.DecodeInfo{}, true
		}

		return info, true
	}

	_, info, err := flagspec.UnmarshalFlags(obj.Bytes, obj.Format, flagspec.WithMaxSteps(maxSteps))
	if err != nil {
		return flagspec.DecodeInfo{}, false
	}

	return info, false
}

// PublicFlagSetDigest computes the checksum and byte size of doc with all API keys stripped, so served metadata and
// logs never expose an unsalted hash of API keys.
func PublicFlagSetDigest(doc *flagspec.FlagSetFile) (flagspec.Checksum, int64, error) {
	if doc == nil {
		return flagspec.Checksum{}, 0, fmt.Errorf("%w: nil flag-set document", ErrDecode)
	}

	redacted := *doc
	redacted.FlagSets = slices.Clone(doc.FlagSets)

	for i := range redacted.FlagSets {
		redacted.FlagSets[i].APIKeys = nil
	}

	body, err := flagspec.MarshalFlagSet(&redacted)
	if err != nil {
		return flagspec.Checksum{}, 0, fmt.Errorf("marshal redacted flag-set document: %w", err)
	}

	return flagspec.ChecksumOf(body), int64(len(body)), nil
}

// parseDoc decodes a flag-set document.
func parseDoc(obj *Object) *parsedDoc {
	doc, info, err := flagspec.UnmarshalFlagSet(obj.Bytes)
	if err != nil {
		return &parsedDoc{err: fmt.Errorf("%w: %w", ErrDecode, err)}
	}

	publicSum, _, err := PublicFlagSetDigest(doc)
	if err != nil {
		return &parsedDoc{err: err}
	}

	return &parsedDoc{
		doc:            doc,
		publicChecksum: publicSum.Value,
		unknownFields:  CapUnknownFieldPaths(info.UnknownFields),
		unknownCount:   len(info.UnknownFields),
	}
}

// contentHash hashes the canonical form of a parsed flag: the JSON encoding of the flag, in which map keys are
// sorted. It does not depend on the bytes the flag was read from (format, comments, key order). A flag that has
// no JSON encoding (for example a NaN in its metadata) gets a hash of the checksum of its object and of its key:
// it may report a change that is not one, and never misses a change.
func contentHash(fl *flagdef.InternalFlag, checksum, key string) (uint64, bool) {
	data, err := json.Marshal(fl, jsonkit.Wire())
	if err != nil {
		return mixString(mixString(fnvOffset, checksum), key), false
	}

	return hashBytes(data), true
}

// yamlFormat tells whether a flags object is read as YAML by both readers of the flag file.
func yamlFormat(format string) bool {
	switch strings.ToLower(format) {
	case "", flagspec.FormatYAML, "yml":
		return true
	default:
		return false
	}
}

// copyRef copies the segments that a flag uses from one table to another, when it uses some.
func copyRef(dst, src map[string][]string, flag string) {
	if names, ok := src[flag]; ok {
		dst[flag] = names
	}
}

func (p *parsedFlags) setWide(name, reason string) {
	if p.wide == nil {
		p.wide = map[string]string{}
	}

	p.wide[name] = reason
}

// copyWide copies the wide-number refusal reason of a flag from one table to another, when it has one.
func copyWide(dst, src map[string]string, flag string) map[string]string {
	if reason, ok := src[flag]; ok {
		if dst == nil {
			dst = map[string]string{}
		}

		dst[flag] = reason
	}

	return dst
}

// buildTable merges a parse result with the previous table of the same object (last-known-good per flag):
// a flag that failed validation keeps its previous definition, and a flag whose definition did not change
// keeps its previous pointer, so unchanged flags exist once across versions. fresh says that parsed was parsed
// for this object just now (nobody else holds its map), so it may be updated to the kept pointers.
func buildTable(parsed *parsedFlags, prev *objState, fresh bool) tables {
	rejected := make([]FlagRejection, 0, len(parsed.rejected))

	hasPrev := prev != nil && prev.loaded
	if !hasPrev && len(parsed.rejected) == 0 {
		enc, encoded := encodeFlags(parsed.valid, slices.Collect(maps.Keys(parsed.valid)), nil)

		return tables{
			flags:    parsed.valid,
			hashes:   parsed.hashes,
			enc:      enc,
			refs:     parsed.refs,
			wide:     parsed.wide,
			rejected: rejected,
			encoded:  encoded,
		}
	}

	flags := make(map[string]*flagdef.InternalFlag, len(parsed.valid)+len(parsed.rejected))
	hashes := make(map[string]uint64, len(parsed.valid)+len(parsed.rejected))
	refs := maps.Clone(parsed.refs)
	wide := maps.Clone(parsed.wide)
	carried := encodings{}
	toEncode := make([]string, 0, len(parsed.valid))

	for key, candidate := range parsed.valid {
		flags[key], hashes[key] = candidate, parsed.hashes[key]

		if hasPrev {
			if old, ok := prev.flags[key]; ok && old.SameDefinition(candidate) {
				flags[key], hashes[key] = old, prev.hashes[key]
				// the running flag keeps its encodings: the bytes are held once, and made once
				keepEncoding(carried, key, prev.enc[key])

				if fresh {
					// the parse result is not shared yet: it keeps the running pointer too, so the flag is held once
					parsed.valid[key] = old
				}

				continue
			}
		}

		toEncode = append(toEncode, key)
	}

	for _, rej := range parsed.rejected {
		report := FlagRejection{Flag: rej.flag, Reason: rej.reason}

		if hasPrev {
			if old, ok := prev.flags[rej.flag]; ok {
				flags[rej.flag], hashes[rej.flag] = old, prev.hashes[rej.flag]
				keepEncoding(carried, rej.flag, prev.enc[rej.flag])

				report.Kept = true

				copyRef(refs, prev.refs, rej.flag)
				wide = copyWide(wide, prev.wide, rej.flag)
			}
		}

		rejected = append(rejected, report)
	}

	enc, encoded := encodeFlags(flags, toEncode, carried)

	return tables{
		flags: flags, hashes: hashes, enc: enc, refs: refs, wide: wide, rejected: rejected, encoded: encoded,
	}
}

// keepEncoding puts the encodings that the running flag holds in a table, when it holds some.
func keepEncoding(table encodings, key string, held map[string]flagstate.EncodedValue) {
	if held != nil {
		table[key] = held
	}
}
