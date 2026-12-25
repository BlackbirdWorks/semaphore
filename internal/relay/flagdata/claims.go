package flagdata

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

// claimedBy is the words of the reason of a file that lost a claim, before the name of the file that has it.
const claimedBy = " is claimed by "

// publicSet identifies a served public flag set for warning logs.
type publicSet struct {
	file string
	name string
}

// result is what a pass computed.
type result struct {
	bodies map[string][]byte
	// publicNames are the names of the objects that a flag set without API keys lists, keyedNames those that one with
	// keys lists.
	publicNames map[string]struct{}
	keyedNames  map[string]struct{}
	sum         string
	publicSum   string
	// dates is the identity of the modification times of the objects: it differs when the same bytes were written again.
	dates         string
	objects       []flagspec.Object
	publicObjects []flagspec.Object
	public        []publicSet
	flagSets      int
	flags         int
}

// claimant is a flag set file in the choice of what to serve.
type claimant struct {
	// chosen is what the file serves: nil when it is invalid, a stub when it holds its claims with nothing to serve.
	chosen *variant
	// keep is the version that the file falls back to in the next pass: its last good version.
	keep   *variant
	unt    *unit
	reason string
	kind   ProblemKind
}

// picked is what the claimants chose: the versions to build into the generation, and the files that are not served as
// they are.
type picked struct {
	invalid  []Problem
	selected []*variant
	origins  []string
	public   []publicSet
}

// collected is what the chosen versions are made of: the flag set documents, the distinct objects with their bodies,
// and the sizes by checksum.
type collected struct {
	bodies         map[string][]byte
	distinct       map[string]int64
	publicDistinct map[string]int64
	objects        []flagspec.Object
	publicObjects  []flagspec.Object
	docs           []*flagspec.FlagSetFile
	flags          int
}

// content maps the objects of the generation to the content that the engine takes.
func (r *result) content() map[string]flagruntime.Object {
	out := make(map[string]flagruntime.Object, len(r.objects))

	for i := range r.objects {
		obj := &r.objects[i]
		out[obj.Name] = flagruntime.Object{
			Place:    obj.Connection + "/" + obj.Key,
			Kind:     obj.Kind,
			Format:   obj.Format,
			Checksum: obj.Checksum.Value,
			Bytes:    r.bodies[obj.Name],
			Modified: modifiedOf(obj),
			Origin:   flagruntime.OriginOf(obj.Connection, obj.Key),
		}

		held := out[obj.Name]
		_, public := r.publicNames[obj.Name]
		_, keyed := r.keyedNames[obj.Name]
		held.KeyedOnly, held.KeyedToo = !public, public && keyed
		out[obj.Name] = held
	}

	return out
}

// pick collects the chosen version of each claimant.
func pick(claimants []*claimant) *picked {
	got := &picked{}

	for _, claim := range claimants {
		chosen := claim.chosen
		if chosen != nil && !chosen.stub {
			got.selected = append(got.selected, chosen)
			got.origins = append(got.origins, claim.unt.origin)

			if len(chosen.keys) == 0 {
				got.public = append(got.public, publicSet{file: claim.unt.label, name: chosen.name})
			}
		}

		if chosen != nil && chosen == claim.unt.cur {
			// served as it is: the files that fall back to their last good content are told apart
			got.invalid = append(got.invalid, claim.unt.fileProblems...)
		}

		if !claim.unt.ghost && (chosen == nil || chosen != claim.unt.cur) {
			got.invalid = append(
				got.invalid,
				Problem{
					File: claim.unt.label, Reason: claim.reason, Kind: claim.kind,
					KeptPrevious: chosen != nil && !chosen.stub, bytesRead: claim.unt.defRead,
				},
			)
		}
	}

	return got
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
		claim := &claimant{unt: unt, keep: unt.servable(c.lastGood[unt.id])}

		if unt.err != nil {
			claim.reason, claim.kind = unt.err.Error(), unt.kind
		}

		claimants = append(claimants, claim)
	}

	c.assignClaims(claimants)

	got := pick(claimants)
	invalid, selected, origins := got.invalid, got.selected, got.origins

	slices.SortFunc(invalid, func(a, b Problem) int { return strings.Compare(a.File, b.File) })
	slices.SortFunc(got.public, func(a, b publicSet) int {
		return cmp.Or(strings.Compare(a.file, b.file), strings.Compare(a.name, b.name))
	})

	res, err := c.assemble(selected, origins)
	if err != nil {
		return nil, nil, err
	}

	res.public = got.public
	res.publicNames, res.keyedNames = publicNamesOf(selected), namesListed(selected, true)

	// a claim moved only when the generation that holds the move was built
	c.trackClaims(claimants)

	// the files of a version that the generation serves are its last good content now
	for _, claim := range claimants {
		if claim.unt.public() {
			claim.unt.forgetKeyed(c.lastGood[claim.unt.id])
		}

		if claim.chosen != nil && claim.chosen == claim.unt.cur && claim.unt.pending != nil {
			claim.unt.good, claim.unt.pending = claim.unt.pending, nil
		}
	}

	// the choice is the served state only now that the generation is built
	next := map[string]*variant{}

	for _, claim := range claimants {
		if claim.keep != nil {
			next[claim.unt.id] = claim.keep
		}
	}

	c.lastGood = next

	return res, invalid, nil
}

// public tells that the flag set file is known to claim no API key now.
func (u *unit) public() bool { return u.claims != nil && len(u.claims.keys) == 0 }

// servable is the last good version that the file may fall back to: a flag set without keys never takes one that
// holds content read under keys.
func (u *unit) servable(last *variant) *variant {
	if last != nil && u.public() && last.readUnderKeys() {
		return nil
	}

	return last
}

// forgetKeyed drops the content that was read under keys, once a generation is built with the flag set public: it
// never serves again, not even when the flag set gets keys back.
func (u *unit) forgetKeyed(last *variant) {
	held := len(u.good)
	maps.DeleteFunc(u.good, func(_ string, file heldFile) bool { return file.underKeys })

	if len(u.good) < held || (last != nil && last.readUnderKeys()) {
		u.withheld = true
	}
}

// claimOrder sorts the files in the order that decides every claim: the earlier source first, then the smaller object
// key.
func claimOrder(first, second *claimant) int {
	return cmp.Or(cmp.Compare(first.unt.rank, second.unt.rank), strings.Compare(first.unt.origin, second.unt.origin))
}

// assignClaims decides every name, API key and public flag key by what the files claim now, in two phases, so that
// the claims are a function of the files and their order alone and never of what a replica served before.
//
// Phase one goes through the files in order and gives each claim of a file whose flag set file is readable now to the
// first file that makes it. A file that loses a claim is invalid, whatever its last good version says. A file that
// keeps its claims serves its current version; when that is not usable it serves its last good content under its
// current name and API keys, or holds the claims with nothing to serve.
//
// Phase two is for the files whose flag set file is not readable now: a file that has a last good version keeps serving
// it with its old claims, but only when nobody owns one of them after phase one.
func (c *Consumer) assignClaims(claimants []*claimant) {
	ordered := slices.Clone(claimants)
	slices.SortFunc(ordered, claimOrder)

	owners := map[string]*claimant{}

	var fallbacks []*claimant

	for _, claim := range ordered {
		if claim.unt.claims == nil {
			continue
		}

		now := claim.unt.cur
		if now == nil {
			now = c.stubOf(claim.unt)
		}

		if label, owner := firstLoss(now, claim, owners); owner != nil {
			claim.lose(label, owner)

			continue
		}

		claim.chosen = now
		register(owners, now, claim)

		if now.stub {
			fallbacks = append(fallbacks, claim)
		} else {
			claim.keep = now
		}
	}

	// the last good content of a file that holds its claims: its flag keys, when it is public, are taken only when no
	// file claims them now
	for _, claim := range fallbacks {
		c.serveLastGood(claim, owners)
	}

	dropChangedUnserved(ordered)
	assignPhaseTwo(ordered, owners)
}

// dropChangedUnserved clears last-good content for any readable file whose key list changed but that lost a claim or
// failed to rederive, so a later transient read failure or typo cannot resurrect the old keys.
func dropChangedUnserved(ordered []*claimant) {
	for _, claim := range ordered {
		if claim.unt.claims == nil || claim.keep == nil {
			continue
		}

		if (claim.chosen == nil || claim.chosen.stub) && !sameKeySet(claim.keep.keys, claim.unt.claims.keys) {
			claim.keep = nil
		}
	}
}

// assignPhaseTwo keeps serving the last good version of files that are unreadable now, except when their API key
// settings are invalid or another file owns one of their old claims.
func assignPhaseTwo(ordered []*claimant, owners map[string]*claimant) {
	for _, claim := range ordered {
		if claim.unt.kind == ProblemInvalidKeys {
			// Invalid or missing API key settings never fall back to previously served keys or public access.
			claim.keep = nil

			continue
		}

		last := claim.keep
		if claim.unt.claims != nil || last == nil {
			continue
		}

		if label, owner := firstLoss(last, claim, owners); owner != nil {
			// the file is not readable now: the owner is the reason it is not served
			claim.reason, claim.kind = "", ""
			claim.lose(label, owner)

			continue
		}

		claim.chosen = last
		register(owners, last, claim)
	}
}

// sameKeySet reports whether two API key lists contain the same set of keys, ignoring order.
func sameKeySet(a, b []string) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}

	left := slices.Clone(a)
	right := slices.Clone(b)

	slices.Sort(left)
	slices.Sort(right)

	left = slices.Compact(left)
	right = slices.Compact(right)

	return slices.Equal(left, right)
}

// serveLastGood gives a file that holds its claims with nothing to serve its last good content under its current name
// and API keys. The file stays a stub when it has none, or when a flag key of that content is claimed by another file.
func (c *Consumer) serveLastGood(claim *claimant, owners map[string]*claimant) {
	if claim.keep == nil {
		return
	}

	vari, err := c.rederive(claim.unt, claim.keep)
	if err != nil {
		return
	}

	if _, owner := firstLoss(vari, claim, owners); owner != nil {
		return
	}

	claim.chosen = vari
	claim.keep = vari
	register(owners, vari, claim)
}

// rederive is the content of a version under the name and API keys that the flag set file claims now.
func (c *Consumer) rederive(unt *unit, last *variant) (*variant, error) {
	setObj := last.objs[len(last.objs)-1]
	set := last.doc.FlagSets[0]
	set.Name = unt.claims.name
	set.APIKeys = slices.Clone(unt.claims.keys)

	vari := &variant{
		name: set.Name, keys: slices.Clone(set.APIKeys), objs: slices.Clone(last.objs[:len(last.objs)-1]),
	}

	modified := time.Time{}
	if setObj.obj.Modified != nil {
		modified = *setObj.obj.Modified
	}

	return c.finish(vari, &set, unt.ref, modified)
}

// register records the claims of a version as the claims of a file.
func register(owners map[string]*claimant, vari *variant, claim *claimant) {
	for _, id := range claimsOfVariant(vari) {
		owners[id] = claim
	}
}

// lose marks a file that lost a claim to another file: it is not served, and the reason is the first problem it has.
func (c *claimant) lose(label string, owner *claimant) {
	c.chosen = nil

	if c.reason == "" {
		c.reason, c.kind = lostReason(label, owner, c), ProblemLost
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
func firstLoss(vari *variant, claim *claimant, owners map[string]*claimant) (string, *claimant) {
	for _, id := range claimsOfVariant(vari) {
		if owner := owners[id]; owner != nil && owner != claim {
			return claimLabel(id), owner
		}
	}

	return "", nil
}

// claimLabel words a claim for a message: an API key is never named or hashed.
func claimLabel(id string) string {
	kind, what, _ := strings.Cut(id, "\x00")

	switch kind {
	case "n":
		return "the flag set name " + strconv.Quote(what)
	case "k":
		return "an API key"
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

// publicNamesOf are the names of the objects that the versions without API keys list.
func publicNamesOf(versions []*variant) map[string]struct{} { return namesListed(versions, false) }

// namesListed are the names of the objects that the versions with API keys, or those without, list.
func namesListed(versions []*variant, keyed bool) map[string]struct{} {
	out := map[string]struct{}{}

	for _, vari := range versions {
		if (len(vari.keys) > 0) != keyed {
			continue
		}

		for i := range vari.objs {
			out[vari.objs[i].obj.Name] = struct{}{}
		}
	}

	return out
}

// manifestChecksum computes the sha256 of the canonical manifest document for objects with modification times cleared.
func manifestChecksum(objects []flagspec.Object) (string, error) {
	// the identity of the content leaves out the modification times: a file written again with the same bytes is no new
	// generation
	bare := flagspec.Document{
		APIVersion: flagspec.APIVersion, Kind: flagspec.DocumentKindManifest, Channel: Channel, Generation: 1,
		Objects: slices.Clone(objects),
	}

	slices.SortFunc(bare.Objects, func(a, b flagspec.Object) int { return strings.Compare(a.Name, b.Name) })

	for i := range bare.Objects {
		bare.Objects[i].Modified = nil
	}

	canonical, err := flagspec.Marshal(&bare)
	if err != nil {
		return "", fmt.Errorf("%w: marshal document: %w", ErrGeneration, err)
	}

	sum := sha256.Sum256(canonical)

	return hex.EncodeToString(sum[:]), nil
}

// assemble builds the generation of the chosen versions and validates it as a whole.
func (c *Consumer) assemble(selected []*variant, origins []string) (*result, error) {
	col := collectObjects(selected, origins)
	objects, publicObjects, distinct := col.objects, col.publicObjects, col.distinct
	total := sumOf(distinct)

	switch {
	case len(objects) > c.cfg.MaxObjects:
		return nil, fmt.Errorf("%w: %d objects, the limit is %d", ErrGeneration, len(objects), c.cfg.MaxObjects)
	case total > c.cfg.MaxTotalBytes:
		if publicTotal := sumOf(col.publicDistinct); publicTotal > c.cfg.MaxTotalBytes {
			return nil, fmt.Errorf("%w: the distinct objects total %d bytes, the limit is %d", ErrGeneration,
				publicTotal, c.cfg.MaxTotalBytes)
		}

		return nil, fmt.Errorf("%w: the distinct objects exceed the %d byte limit", ErrGeneration, c.cfg.MaxTotalBytes)
	}

	slices.SortFunc(objects, func(a, b flagspec.Object) int { return strings.Compare(a.Name, b.Name) })
	slices.SortFunc(publicObjects, func(a, b flagspec.Object) int { return strings.Compare(a.Name, b.Name) })

	doc := &flagspec.Document{
		APIVersion: flagspec.APIVersion, Kind: flagspec.DocumentKindManifest, Channel: Channel, Generation: 1,
		Objects: objects,
	}

	err := flagspec.Validate(doc, flagspec.WithMaxObjects(c.cfg.MaxObjects))
	if err == nil {
		err = flagspec.ValidateFlagSets(col.docs, doc)
	}

	if err != nil {
		return nil, fmt.Errorf("%w: the flag sets together: %w", ErrGeneration, err)
	}

	sum, err := manifestChecksum(objects)
	if err != nil {
		return nil, err
	}

	publicSum, err := manifestChecksum(publicObjects)
	if err != nil {
		return nil, err
	}

	return &result{
		objects:       objects,
		publicObjects: publicObjects,
		bodies:        col.bodies,
		dates:         datesOf(objects),
		sum:           sum,
		publicSum:     publicSum,
		flagSets:      len(col.docs),
		flags:         col.flags,
	}, nil
}

// datesOf is the identity of the modification times of the objects, in the order of their names.
func datesOf(objects []flagspec.Object) string {
	hash := sha256.New()

	for i := range objects {
		_, _ = hash.Write([]byte(objects[i].Name + "\x00" + stamp(modifiedOf(&objects[i])) + "\x00"))
	}

	return hex.EncodeToString(hash.Sum(nil))
}

// modifiedOf is the modification time of a manifest object, zero when there is none.
func modifiedOf(obj *flagspec.Object) time.Time {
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

// collectObjects lists the objects of the chosen versions once each, in the order of the names of their files.
func collectObjects(selected []*variant, origins []string) *collected {
	col := &collected{
		bodies: map[string][]byte{}, distinct: map[string]int64{}, publicDistinct: map[string]int64{},
		docs: make([]*flagspec.FlagSetFile, 0, len(selected)),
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
			pub := obj.publicObject()
			col.objects = append(col.objects, obj.obj)
			col.publicObjects = append(col.publicObjects, pub)
			col.bodies[obj.obj.Name] = obj.body
			col.distinct[obj.obj.Checksum.Value] = obj.obj.Size
			col.publicDistinct[pub.Checksum.Value] = pub.Size
			col.flags += obj.flags
		}
	}

	return col
}

// trackClaims notes who serves each claim, and which claims changed hands since the last pass while the first pull is
// open.
func (c *Consumer) trackClaims(claimants []*claimant) {
	now := map[string]claimHolder{}

	for _, claim := range claimants {
		if claim.unt.ghost || claim.chosen == nil || claim.chosen.stub {
			continue
		}

		for _, id := range claimsOfVariant(claim.chosen) {
			now[id] = claimHolder{file: claim.unt.label, set: claim.chosen.name}
		}
	}

	if c.firstPullOpen {
		for id, holder := range now {
			if was, ok := c.claimed[id]; ok && was.file != holder.file {
				c.moves = append(c.moves, claimMove{
					kind: claimKindOf(id), set: holder.set, from: was.file, to: holder.file,
				})
			}
		}
	}

	c.claimed = now
}

// claimKindOf is the words for the kind of a claim identity.
func claimKindOf(id string) string {
	switch {
	case strings.HasPrefix(id, "k\x00"):
		return "API key"
	case strings.HasPrefix(id, "p\x00"):
		return "public flag key"
	}

	return "name"
}
