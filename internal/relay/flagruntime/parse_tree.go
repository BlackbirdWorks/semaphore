package flagruntime

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/modules/core/dto"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// parseTree reads a YAML or JSON flags object. The file is parsed once: the same tree gives the flags
// and the report of the unknown fields (the engine parser and the format reader each parsed it before).
//
// When the top level of the file is a plain mapping (see [flagspec.FlagsTree.Entries]) every flag has a digest of
// its text, and a flag whose digest equals the one of the same name in prev, the running state of the object, is not
// decoded, converted, validated or hashed again: the definition, hash, segment references and format check that prev
// holds are taken over. A flag is shared and never written after the build, so the generation that held it first and
// the one that takes it over hold the same value. Anything else (a merge key, an alias, a duplicate key, a text that
// the decoder refuses) is read as a whole, and gives the answers of the whole-file readers.
type resolvedTree struct {
	tree   *flagspec.FlagsTree
	isJSON bool
	taken  bool
}

// heldFlags is what the previous state of an object holds to take flags over.
type heldFlags struct {
	prev *objState
}

// checkResults are the format checks of the flags of a file, in the order of its entries.
type checkResults struct {
	// results holds the check of every entry that was run now, by index.
	results map[int]flagspec.FlagCheck
	// held says that the previous record of the entry stands.
	held map[int]flagSource
	// reused is the number of checks that came from the read of the tree that the caller handed over, not from a
	// second read of the flag.
	reused int
	// skipped is true when no check applies: the file has a second document, or one flag failed its check.
	skipped bool
}

func parseTree(ctx context.Context, svc *flagdef.Service, obj *Object, prev *objState, cfg parseConfig) *parsedFlags {
	resolved, errResult := resolveFlagsTree(ctx, svc, obj, cfg)
	if errResult != nil {
		return errResult
	}

	var handed map[string]dto.DTO
	if resolved.taken {
		// the decode belongs to the tree: whoever claimed the tree reads it, and it is gone after this build
		handed = obj.Decoded.take()
	}

	out := readTree(ctx, svc, resolved.tree, obj, prev, resolved.isJSON, handed, cfg)
	out.treeTaken = resolved.taken

	if resolved.taken {
		// the object is read: the nodes are free now, not when the content that holds the tree is
		resolved.tree.Release()
	}

	return out
}

func resolveFlagsTree(
	ctx context.Context,
	svc *flagdef.Service,
	obj *Object,
	cfg parseConfig,
) (resolvedTree, *parsedFlags) {
	tree, taken := obj.Tree, obj.Tree != nil
	if taken {
		// a tree is read by the first build that gets it: the next one parses the bytes, as it must
		taken = tree.Take()
	}

	if taken {
		return resolvedTree{tree: tree, isJSON: tree.IsJSON() || jsonFormat(obj), taken: true}, nil
	}

	isJSON := jsonFormat(obj)
	if isJSON {
		parsed, err := flagspec.ParseJSONFlagsTree(obj.Bytes, flagspec.WithMaxSteps(cfg.maxSteps))
		if err != nil {
			return resolvedTree{}, parseRaw(ctx, svc, obj, cfg)
		}

		return resolvedTree{tree: parsed, isJSON: true}, nil
	}

	parsed, err := flagspec.ParseFlagsTree(obj.Bytes, flagspec.WithMaxSteps(cfg.maxSteps))
	if err != nil {
		return resolvedTree{}, &parsedFlags{err: fmt.Errorf("%w: %w", ErrDecode, dto.DecodeFlagsError(err))}
	}

	return resolvedTree{tree: parsed}, nil
}

func jsonFormat(obj *Object) bool {
	return strings.EqualFold(obj.Format, flagspec.FormatJSON)
}

// readTree reads the flags of a tree of the bytes of obj, see [parseTree].
func readTree(
	ctx context.Context,
	svc *flagdef.Service,
	tree *flagspec.FlagsTree,
	obj *Object,
	prev *objState,
	isJSON bool,
	handed map[string]dto.DTO,
	cfg parseConfig,
) *parsedFlags {
	sum := obj.checksum()

	entries, plain := tree.Entries()
	if !plain {
		return fallbackWholeTree(ctx, svc, tree, obj, sum, isJSON, cfg)
	}

	// the flags to read: the ones that prev does not hold with this very text
	held := heldSources(prev, obj.Format)
	fresh := collectFreshEntries(entries, held)

	raw, ok := decodeFreshEntries(tree, obj, fresh, isJSON, handed)
	if !ok {
		return fallbackWholeTree(ctx, svc, tree, obj, sum, isJSON, cfg)
	}

	out := &parsedFlags{
		valid:     make(map[string]*flagdef.InternalFlag, len(entries)),
		hashes:    make(map[string]uint64, len(entries)),
		refs:      map[string][]string{},
		sources:   make(map[string]flagSource, len(entries)),
		inProcess: cfg.inProcess,
	}

	checks := checkEntries(tree, entries, held)
	out.reused = len(entries) - len(fresh)
	out.checksReused = checks.reused

	out.populateTreeFlags(ctx, svc, entries, held, prev, raw, checks, sum)

	out.unknownCount, out.unknownFields = checks.report(tree, out.sources, entries)

	return out
}

func fallbackWholeTree(
	ctx context.Context,
	svc *flagdef.Service,
	tree *flagspec.FlagsTree,
	obj *Object,
	sum string,
	isJSON bool,
	cfg parseConfig,
) *parsedFlags {
	if isJSON {
		return parseRaw(ctx, svc, obj, cfg)
	}

	return parseWhole(ctx, svc, tree, sum, cfg.inProcess)
}

func collectFreshEntries(entries []flagspec.FlagEntry, held heldFlags) []flagspec.FlagEntry {
	fresh := make([]flagspec.FlagEntry, 0, len(entries))
	for i := range entries {
		if src, ok := held.source(entries[i].Name); ok && src.digest == entries[i].Digest {
			continue
		}

		fresh = append(fresh, entries[i])
	}

	return fresh
}

func decodeFreshEntries(
	tree *flagspec.FlagsTree, obj *Object, fresh []flagspec.FlagEntry, isJSON bool, handed map[string]dto.DTO,
) (map[string]dto.DTO, bool) {
	if len(fresh) == 0 {
		return nil, true
	}

	if len(handed) > 0 && (!isJSON || tree.IsJSON()) {
		return decodeMissingEntries(tree, fresh, handed)
	}

	var (
		raw map[string]dto.DTO
		err error
	)

	switch {
	case tree.IsJSON():
		raw, err = dto.ConvertToFlagStruct(flagspec.EncodeJSONEntries(fresh), flagspec.FormatJSON)
	case isJSON:
		raw, err = dto.ConvertToFlagStruct(obj.Bytes, obj.Format)
	default:
		raw = make(map[string]dto.DTO, len(fresh))
		err = tree.DecodeEntries(fresh, &raw)
	}

	if err != nil {
		return nil, false
	}

	if (!isJSON || tree.IsJSON()) && len(raw) != len(fresh) {
		return nil, false
	}

	return raw, true
}

// decodeMissingEntries gives the decode of the fresh entries: the flags that the validation decoded from this tree as
// they are, and the others decoded from the tree. A flag is decoded once whichever side it comes from.
func decodeMissingEntries(
	tree *flagspec.FlagsTree, fresh []flagspec.FlagEntry, handed map[string]dto.DTO,
) (map[string]dto.DTO, bool) {
	raw := make(map[string]dto.DTO, len(fresh))

	var missing []flagspec.FlagEntry

	for i := range fresh {
		def, ok := handed[fresh[i].Name]
		if !ok {
			missing = append(missing, fresh[i])

			continue
		}

		raw[fresh[i].Name] = def
	}

	if len(missing) == 0 {
		return raw, true
	}

	rest, ok := decodeFreshEntries(tree, nil, missing, false, nil)
	if !ok {
		return nil, false
	}

	maps.Copy(raw, rest)

	return raw, len(raw) == len(fresh)
}

func (p *parsedFlags) populateTreeFlags(
	ctx context.Context,
	svc *flagdef.Service,
	entries []flagspec.FlagEntry,
	held heldFlags,
	prev *objState,
	raw map[string]dto.DTO,
	checks *checkResults,
	sum string,
) {
	for i := range entries {
		entry := &entries[i]
		src := flagSource{digest: entry.Digest}

		if old, ok := held.source(entry.Name); ok && old.digest == entry.Digest {
			src = old

			p.reuseFlag(entry.Name, prev)
		} else {
			def := raw[entry.Name]
			src.valid = p.accept(ctx, svc, entry.Name, sum, &def)
		}

		src.unknown, src.steps, src.checked = checks.of(i)
		p.sources[entry.Name] = src
	}
}

func (p *parsedFlags) reuseFlag(name string, prev *objState) {
	p.valid[name], p.hashes[name] = prev.flags[name], prev.hashes[name]

	if refs, has := prev.refs[name]; has {
		p.refs[name] = refs
	}

	if p.inProcess {
		if reason, has := prev.wide[name]; has {
			p.setWide(name, reason)
		}
	}
}

// parseWhole reads a tree as a whole: the engine parser decodes the whole file, the format reader checks the whole
// file, and every flag is read. It is the answer for a file that is not a plain mapping.
func parseWhole(
	ctx context.Context, svc *flagdef.Service, tree *flagspec.FlagsTree, sum string, inProcess bool,
) *parsedFlags {
	var raw map[string]dto.DTO

	err := tree.Decode(&raw)
	if err != nil {
		named := dto.NameYAMLFlags(tree.Document(), err)

		return &parsedFlags{err: fmt.Errorf("%w: %w", ErrDecode, dto.DecodeFlagsError(named))}
	}

	out := &parsedFlags{
		valid:     make(map[string]*flagdef.InternalFlag, len(raw)),
		hashes:    make(map[string]uint64, len(raw)),
		refs:      map[string][]string{},
		inProcess: inProcess,
	}

	names := make([]string, 0, len(raw))

	for name := range raw {
		names = append(names, name)
	}

	slices.Sort(names)

	info, uerr := tree.UnknownFields()
	if uerr == nil && len(info.UnknownFields) > 0 {
		out.unknownCount = len(info.UnknownFields)
		out.unknownFields = CapUnknownFieldPaths(info.UnknownFields)
	}

	for _, name := range names {
		def := raw[name]
		out.accept(ctx, svc, name, sum, &def)
	}

	return out
}

// accept converts and validates one flag. A flag that is valid is added to the tables, with its hash and segment
// references, and accept returns true when the hash is the one of its content; an invalid one is listed as rejected.
func (p *parsedFlags) accept(ctx context.Context, svc *flagdef.Service, name, sum string, def *dto.DTO) bool {
	converted := def.Convert()

	verr := converted.IsValidContext(ctx, svc)
	if verr != nil {
		p.rejected = append(p.rejected, rejection{flag: name, reason: verr.Error()})

		return false
	}

	hash, exact := contentHash(&converted, sum, name)

	p.valid[name] = &converted
	p.hashes[name] = hash

	if used := converted.SegmentNames(svc); len(used) > 0 {
		p.refs[name] = used
	}

	if p.inProcess {
		if reason := converted.WideNumberRefusal(); reason != "" {
			p.setWide(name, reason)
		}
	}

	return exact
}

// heldSources returns the flags that the previous state of an object can give back, none when it holds none read by
// the same reader.
func heldSources(prev *objState, format string) heldFlags {
	if prev == nil || !prev.loaded || prev.format != format || prev.sources == nil {
		return heldFlags{}
	}

	return heldFlags{prev: prev}
}

// source returns the record of a flag that the previous state holds as accepted, with its definition and hash.
func (h heldFlags) source(name string) (flagSource, bool) {
	if h.prev == nil {
		return flagSource{}, false
	}

	src, ok := h.prev.sources[name]
	if !ok || !src.valid || h.prev.flags[name] == nil {
		return flagSource{}, false
	}

	if _, hashed := h.prev.hashes[name]; !hashed {
		return flagSource{}, false
	}

	return src, true
}

// checkEntries runs the format check of the flags whose check the previous state does not hold. The checks must run
// after the decode: they rewrite time nodes. A file with a second document reports no unknown fields and is not
// checked; the first flag that fails its check ends the checks, as the check of the whole file ends there.
func checkEntries(tree *flagspec.FlagsTree, entries []flagspec.FlagEntry, held heldFlags) *checkResults {
	res := &checkResults{results: map[int]flagspec.FlagCheck{}, held: map[int]flagSource{}}

	if !tree.Single() {
		res.skipped = true

		return res
	}

	for i := range entries {
		if src, ok := held.record(entries[i].Name); ok && src.digest == entries[i].Digest && src.checked {
			res.held[i] = src

			continue
		}

		if check, done := tree.Checked(&entries[i]); done {
			// the validation of the file made this very check on this very text
			res.results[i] = check
			res.reused++

			continue
		}

		check, err := tree.CheckEntry(&entries[i])
		if err != nil {
			res.skipped = true
			res.results = nil

			return res
		}

		res.results[i] = check
	}

	return res
}

// record returns the record of a flag of the previous state, whether or not the flag was accepted.
func (h heldFlags) record(name string) (flagSource, bool) {
	if h.prev == nil {
		return flagSource{}, false
	}

	src, ok := h.prev.sources[name]

	return src, ok
}

// of returns the unknown fields, the steps and whether the check is known for the entry i.
func (c *checkResults) of(i int) ([]string, int, bool) {
	if c.skipped {
		return nil, 0, false
	}

	if held, ok := c.held[i]; ok {
		return held.unknown, held.steps, true
	}

	check := c.results[i]

	return check.Unknown, check.Steps, true
}

// report lists the unknown fields of the file, in the order of the whole-file check: by flag name, then in the order
// of the flag. It reports none when no check applies or when the checks of all flags are more work than the check of a
// file allows.
func (c *checkResults) report(
	tree *flagspec.FlagsTree,
	sources map[string]flagSource,
	entries []flagspec.FlagEntry,
) (int, []string) {
	if c.skipped {
		return 0, nil
	}

	steps := 0

	var all []string

	for i := range entries {
		src := sources[entries[i].Name]
		steps += src.steps
		all = append(all, src.unknown...)
	}

	if tree.StepsExceeded(steps) || len(all) == 0 {
		return 0, nil
	}

	return len(all), CapUnknownFieldPaths(all)
}
