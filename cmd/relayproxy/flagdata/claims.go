package flagdata

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmdhelpers/cmdlog"
	"github.com/blackbirdworks/semaphore/controlplane"
)

// result is what a pass computed.
type result struct {
	bodies map[string][]byte
	sum    string
	// dates is the identity of the modification times of the objects: it differs when the same bytes were written again.
	dates    string
	objects  []controlplane.ManifestObject
	flagSets int
	flags    int
}

// content maps the objects of the generation to the content that the engine takes.
func (r *result) content() map[string]flagruntime.Object {
	out := make(map[string]flagruntime.Object, len(r.objects))

	for i := range r.objects {
		obj := &r.objects[i]
		out[obj.Name] = flagruntime.Object{
			Kind:     obj.Kind,
			Format:   obj.Format,
			Checksum: obj.Checksum.Value,
			Bytes:    r.bodies[obj.Name],
			Modified: modifiedOf(obj),
			Origin:   flagruntime.OriginOf(obj.Connection, obj.Key),
		}
	}

	return out
}

// claimant is a flag set file in the choice of what to serve: the versions it may serve, best first.
type claimant struct {
	unt    *unit
	reason string
	cands  []*variant
	idx    int
	// demoted tells that the file lost a claim in the pass that runs.
	demoted bool
}

func (c *claimant) chosen() *variant {
	if c.idx >= len(c.cands) {
		return nil
	}

	return c.cands[c.idx]
}

// demote moves the file to its next version, or to none, and keeps the first reason.
func (c *claimant) demote(reason string) {
	c.demoted = true
	c.reason = cmp.Or(c.reason, reason)
}

// step moves a file that lost a claim in this pass to its next version, once however many claims it lost: a version
// that lost two claims at once does not take the last good version with it.
func (c *claimant) step() bool {
	if !c.demoted {
		return false
	}

	c.demoted = false
	c.idx++

	return true
}

// picked is what the claimants chose: the versions to build into the generation, and the files that are not served as
// they are.
type picked struct {
	invalid  []Problem
	selected []*variant
	origins  []string
}

// pick collects the chosen version of each claimant.
func pick(claimants []*claimant) *picked {
	got := &picked{}

	for _, claim := range claimants {
		chosen := claim.chosen()
		if chosen != nil && !chosen.stub {
			got.selected = append(got.selected, chosen)
			got.origins = append(got.origins, claim.unt.origin)
		}

		if chosen == nil || chosen != claim.unt.cur {
			got.invalid = append(
				got.invalid,
				Problem{File: claim.unt.label, Reason: claim.reason, KeptPrevious: chosen != nil && !chosen.stub},
			)
		}
	}

	return got
}

// versions are the versions of a flag set file that can be served, the best first: the current one, then the last good
// one.
func (c *Consumer) versions(unt *unit) []*variant {
	var out []*variant

	if unt.cur != nil {
		out = append(out, unt.cur)
	}

	last := c.lastGood[unt.id]
	if last != nil && last != unt.cur && (unt.cur == nil || !last.restored) {
		out = append(out, last)
	}

	if len(out) == 0 && unt.claims != nil {
		// no version to serve, and the flag set file itself was read: it holds what it claims
		out = append(out, c.stubOf(unt))
	}

	return out
}

// stubOf is the claims of a flag set file that was read and has nothing to serve (a flag file that it names is missing,
// unreadable or invalid). It serves nothing and is never built into a generation, but it claims its name and API keys.
// A public flag set claims its name only: its flag keys are in its flag files, which are not here.
func (*Consumer) stubOf(unt *unit) *variant {
	return &variant{name: unt.claims.name, keys: slices.Clone(unt.claims.keys), stub: true}
}

// choose picks, for each flag set file, the version to serve: the current one, or the last good one when the current
// one is not usable or loses a name, an API key or a public flag key that another file claims. A claim between files is
// decided by order alone: the file of the earlier source wins (the flags section of the bootstrap file first, then
// the sources in the order of the bootstrap file), and within one source the file with the smaller object key. No
// record of who held it decides anything, so replicas that read the same store agree. It builds the generation.
func (c *Consumer) choose(units []*unit) (*result, []Problem, error) {
	claimants := make([]*claimant, 0, len(units))

	for _, unt := range units {
		claim := &claimant{unt: unt, cands: c.versions(unt)}

		if unt.err != nil {
			claim.reason = unt.err.Error()
		}

		claimants = append(claimants, claim)
	}

	assignClaims(claimants)

	got := pick(claimants)
	invalid, selected, origins := got.invalid, got.selected, got.origins

	slices.SortFunc(invalid, func(a, b Problem) int { return strings.Compare(a.File, b.File) })

	res, err := c.assemble(selected, origins)
	if err != nil {
		return nil, nil, err
	}

	// the choice is the served state only now that the generation is built
	next := map[string]*variant{}

	for _, claim := range claimants {
		if chosen := claim.chosen(); chosen != nil && !chosen.stub {
			next[claim.unt.id] = chosen
		}
	}

	c.lastGood = next

	return res, invalid[:min(len(invalid), maxProblems)], nil
}

// claimedBy is the words of the reason of a file that lost a claim, before the name of the file that has it.
const claimedBy = " is claimed by "

// claimOrder sorts the files in the order that decides every claim: the earlier source first, then the smaller object
// key.
func claimOrder(first, second *claimant) int {
	return cmp.Or(cmp.Compare(first.unt.rank, second.unt.rank), strings.Compare(first.unt.origin, second.unt.origin))
}

// assignClaims goes through the files in order and gives each name, API key and public flag key to the first file
// that claims it. A file that claims something that an earlier file has takes its last good version, and when that one
// claims it too, it has no version: it is invalid. The claims are therefore a function of the files and their order,
// and the file that has a claim is always one that is served (or holds it with nothing to serve), never one that
// lost another claim itself.
func assignClaims(claimants []*claimant) {
	ordered := slices.Clone(claimants)
	slices.SortFunc(ordered, claimOrder)

	owners := map[string]*claimant{}

	for _, claim := range ordered {
		for claim.chosen() != nil {
			label, owner := firstLoss(claim, owners)
			if owner == nil {
				break
			}

			claim.demote(lostReason(label, owner, claim))
			claim.step()
		}

		if vari := claim.chosen(); vari != nil {
			for _, id := range claimsOfVariant(vari) {
				owners[id] = claim
			}
		}
	}
}

// claimsOfVariant lists what a version claims, each as an identity of its kind: its name, the hash of each API key, and
// for a public flag set each of its flag keys.
func claimsOfVariant(vari *variant) []string {
	out := []string{"n\x00" + vari.name}

	for _, key := range vari.keys {
		out = append(out, "k\x00"+keyHash(key))
	}

	if len(vari.keys) == 0 {
		for _, flag := range vari.flagKeys {
			out = append(out, "p\x00"+flag)
		}
	}

	return out
}

// firstLoss finds a claim of the chosen version of the file that another file has, and how a message words it.
func firstLoss(claim *claimant, owners map[string]*claimant) (string, *claimant) {
	for _, id := range claimsOfVariant(claim.chosen()) {
		if owner := owners[id]; owner != nil && owner != claim {
			return claimLabel(id), owner
		}
	}

	return "", nil
}

// claimLabel words a claim for a message: an API key is its hash, never the key.
func claimLabel(id string) string {
	kind, what, _ := strings.Cut(id, "\x00")

	switch kind {
	case "n":
		return "the flag set name " + strconv.Quote(what)
	case "k":
		return "the API key " + cmdlog.RedactedValue + " (sha256 " + what[:8] + ")"
	default:
		return "a flag key of the public flag sets"
	}
}

// lostReason says which file has the claim and why it wins: the source it is in, or its object key.
func lostReason(label string, winner, loser *claimant) string {
	if winner.unt.rank != loser.unt.rank {
		return label + claimedBy + winner.unt.label + " in an earlier source"
	}

	return label + claimedBy + winner.unt.label + ", which comes first by its object key"
}

// assemble builds the generation of the chosen versions and validates it as a whole.
func (c *Consumer) assemble(selected []*variant, origins []string) (*result, error) {
	col := collectObjects(selected, origins)
	objects, distinct := col.objects, col.distinct
	total := sumOf(distinct)

	switch {
	case len(objects) > c.cfg.MaxObjects:
		return nil, fmt.Errorf("%w: %d objects, the limit is %d", ErrGeneration, len(objects), c.cfg.MaxObjects)
	case total > c.cfg.MaxTotalBytes:
		return nil, fmt.Errorf("%w: the distinct objects total %d bytes, the limit is %d", ErrGeneration, total,
			c.cfg.MaxTotalBytes)
	}

	slices.SortFunc(objects, func(a, b controlplane.ManifestObject) int { return strings.Compare(a.Name, b.Name) })

	manifest := &controlplane.Manifest{
		APIVersion: controlplane.APIVersion, Kind: controlplane.DocumentKindManifest, Channel: Channel, Generation: 1,
		Objects: objects,
	}

	err := controlplane.ValidateManifest(manifest, controlplane.WithMaxObjects(c.cfg.MaxObjects))
	if err == nil {
		err = controlplane.ValidateFlagSetDocuments(col.docs, manifest)
	}

	if err != nil {
		return nil, fmt.Errorf("%w: the flag sets together: %w", ErrGeneration, err)
	}

	// the identity of the content leaves out the modification times: a file written again with the same bytes is no new
	// generation
	bare := *manifest
	bare.Objects = slices.Clone(objects)

	for i := range bare.Objects {
		bare.Objects[i].Modified = nil
	}

	canonical, err := controlplane.MarshalManifest(&bare)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal manifest: %w", ErrGeneration, err)
	}

	sum := sha256.Sum256(canonical)

	return &result{
		objects:  objects,
		bodies:   col.bodies,
		dates:    datesOf(objects),
		sum:      hex.EncodeToString(sum[:]),
		flagSets: len(col.docs),
		flags:    col.flags,
	}, nil
}

// datesOf is the identity of the modification times of the objects, in the order of their names.
func datesOf(objects []controlplane.ManifestObject) string {
	hash := sha256.New()

	for i := range objects {
		_, _ = hash.Write([]byte(objects[i].Name + "\x00" + stamp(modifiedOf(&objects[i])) + "\x00"))
	}

	return hex.EncodeToString(hash.Sum(nil))
}

// modifiedOf is the modification time of a manifest object, zero when there is none.
func modifiedOf(obj *controlplane.ManifestObject) time.Time {
	if obj.Modified == nil {
		return time.Time{}
	}

	return *obj.Modified
}

// sumOf is the total of the sizes.
func sumOf(sizes map[string]int64) int64 {
	var total int64
	for _, size := range sizes {
		total += size
	}

	return total
}

// collected is what the chosen versions are made of: the flag set documents, the distinct objects with their bodies,
// and the sizes by checksum.
type collected struct {
	bodies   map[string][]byte
	distinct map[string]int64
	objects  []controlplane.ManifestObject
	docs     []*controlplane.FlagSetDocument
	flags    int
}

// collectObjects lists the objects of the chosen versions once each, in the order of the names of their files.
func collectObjects(selected []*variant, origins []string) *collected {
	col := &collected{
		bodies: map[string][]byte{}, distinct: map[string]int64{},
		docs: make([]*controlplane.FlagSetDocument, 0, len(selected)),
	}
	byName := map[string]struct{}{}

	order := make([]int, len(selected))
	for i := range order {
		order[i] = i
	}

	slices.SortFunc(order, func(a, b int) int { return strings.Compare(origins[a], origins[b]) })

	for _, idx := range order {
		col.docs = append(col.docs, selected[idx].doc)

		for i := range selected[idx].objs {
			obj := &selected[idx].objs[i]
			if _, dup := byName[obj.obj.Name]; dup {
				continue
			}

			byName[obj.obj.Name] = struct{}{}
			col.objects = append(col.objects, obj.obj)
			col.bodies[obj.obj.Name] = obj.body
			col.distinct[obj.obj.Checksum.Value] = obj.obj.Size
			col.flags += obj.flags
		}
	}

	return col
}
