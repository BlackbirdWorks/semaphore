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
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/cmdhelpers/cmdlog"
	"github.com/blackbirdworks/semaphore/controlplane"
)

// result is what a pass computed.
type result struct {
	bodies   map[string][]byte
	sum      string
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

// holder says which flag set file holds a name or an API key: id is the name of its object, origin its connection and
// key, until the end of the time it is held for the file after the file released it (zero while the file claims it).
type holder struct {
	until  time.Time
	id     string
	origin string
}

// who is how a message calls the holder.
func (h holder) who() string { return cmp.Or(h.origin, "the flag set file "+h.id) }

// noteClaims records that the holder serves the name, the API keys and, for a public flag set, the flag keys of vari.
func noteClaims(vari *variant, hold holder, owner, keyOwner, pubOwner map[string]holder) {
	owner[vari.name] = hold

	for _, key := range vari.keys {
		keyOwner[keyHash(key)] = hold
	}

	if len(vari.keys) == 0 {
		for _, flag := range vari.flagKeys {
			pubOwner[flag] = hold
		}
	}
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

	return out
}

// choose picks, for each flag set file, the version to serve: the current one, or the last good one when the current
// one is not usable or loses a name, an API key or a public flag key that another file claims. A claim between files is
// decided by the record of who held it in the generation that is served, or released it less than the grace period
// ago; with no record, nobody gets a contested claim (never by the order of the keys of the objects, which whoever can
// write a file can choose). A file that held a claim and is gone in this pass hands it at once to the one file that
// appeared in the same pass and claims it (a move). It builds the generation.
func (c *Consumer) choose(units []*unit, now time.Time) (*result, []Problem, error) {
	c.contests = map[string]Contest{}

	claimants := make([]*claimant, 0, len(units))

	for _, unt := range units {
		claim := &claimant{unt: unt, cands: c.versions(unt)}

		if unt.err != nil {
			claim.reason = unt.err.Error()
		}

		claimants = append(claimants, claim)
	}

	c.holdBack(claimants, now)

	// each pass demotes at least one file or ends: a file has at most two versions
	for range versionsPerFile*len(claimants) + 1 {
		if !c.settleClaims(claimants, now) {
			break
		}
	}

	var (
		invalid  []Problem
		selected []*variant
		origins  []string
		next     = map[string]*variant{}
	)

	for _, claim := range claimants {
		chosen := claim.chosen()
		if chosen != nil {
			selected = append(selected, chosen)
			origins = append(origins, claim.unt.origin)
		}

		if chosen == nil || chosen != claim.unt.cur {
			invalid = append(
				invalid,
				Problem{File: claim.unt.label, Reason: claim.reason, KeptPrevious: chosen != nil},
			)
		}
	}

	slices.SortFunc(invalid, func(a, b Problem) int { return strings.Compare(a.File, b.File) })

	res, err := c.assemble(selected, origins)
	if err != nil {
		return nil, nil, err
	}

	// the choice is the served state only now that the generation is built
	for _, claim := range claimants {
		if chosen := claim.chosen(); chosen != nil {
			next[claim.unt.id] = chosen
		}
	}

	c.lastGood = next

	c.record(selected, origins, now)

	return res, invalid[:min(len(invalid), maxProblems)], nil
}

// holdBack keeps a file that was never served or read in this process from every claim while a flag set file that could
// not be read has no version at all in this process: that file may claim the same name or API key, and nobody can tell,
// because a claim is known only from the content of its file. The wait is at most the claim grace for each such file,
// so a file that stays unreadable never blocks the others for good. The flag set of the bootstrap file is no
// candidate: it is the holder from the start.
func (c *Consumer) holdBack(claimants []*claimant, now time.Time) {
	c.heldBack = 0

	blind, until := c.blindFiles(claimants, now)
	if blind == "" {
		return
	}

	reason := "the flag set file " + blind + " cannot be read yet and may claim the same names or API keys; " +
		"claims are decided when it is read, or at " + until.UTC().Format(time.RFC3339)

	for _, claim := range claimants {
		if len(claim.cands) == 0 || claim.unt.ref == flagsource.BootstrapRef() || c.lastGood[claim.unt.id] != nil {
			continue
		}

		claim.cands = nil
		claim.reason = reason
		c.heldBack++
	}
}

// blindFiles records since when each flag set file that cannot be read has no version, and returns the first of
// them (by name) that is still waited for, with the end of the earliest wait. Empty when nobody is waited for.
func (c *Consumer) blindFiles(claimants []*claimant, now time.Time) (string, time.Time) {
	next := map[string]time.Time{}

	var (
		first string
		until time.Time
	)

	for _, claim := range claimants {
		if !claim.unt.unread || len(claim.cands) > 0 {
			continue
		}

		since, known := c.blindSince[claim.unt.id]
		if !known {
			since = now
		}

		next[claim.unt.id] = since

		end := since.Add(c.cfg.ClaimGrace)
		if c.cfg.ClaimGrace <= 0 || !now.Before(end) {
			continue
		}

		if first == "" || claim.unt.label < first {
			first = claim.unt.label
		}

		if until.IsZero() || end.Before(until) {
			until = end
		}
	}

	c.blindSince = next

	return first, until
}

// record remembers who holds what in the generation that is now computed, and keeps a name or an API key that its
// file released for the file until the grace period is over.
func (c *Consumer) record(selected []*variant, origins []string, now time.Time) {
	owner, keyOwner, pubOwner := map[string]holder{}, map[string]holder{}, map[string]holder{}

	for i, vari := range selected {
		noteClaims(
			vari,
			holder{id: setObjectName(origins[i]), origin: flagsource.Label(origins[i])},
			owner,
			keyOwner,
			pubOwner,
		)
	}

	c.owner = c.carry(owner, c.owner, now)
	c.keyOwner = c.carry(keyOwner, c.keyOwner, now)
	c.pubOwner = c.carry(pubOwner, c.pubOwner, now)
}

// carry adds to the claims of the pass the ones that their file released, as long as they are held. At most maxHeld are
// held: the ones that end first are dropped first.
func (c *Consumer) carry(live, old map[string]holder, now time.Time) map[string]holder {
	if c.cfg.ClaimGrace <= 0 {
		return live
	}

	type heldClaim struct {
		what string
		hold holder
	}

	var held []heldClaim

	for what, hold := range old {
		if _, taken := live[what]; taken {
			continue
		}

		hold.until = c.heldUntil(hold, now)
		if now.Before(hold.until) {
			held = append(held, heldClaim{what: what, hold: hold})
		}
	}

	slices.SortFunc(held, func(a, b heldClaim) int {
		return cmp.Or(b.hold.until.Compare(a.hold.until), strings.Compare(a.what, b.what))
	})

	for _, claim := range held[:min(len(held), maxHeld)] {
		live[claim.what] = claim.hold
	}

	return live
}

// heldUntil is the end of the time that a name or an API key is held for its file: zero in the record while the file
// claims it, so it starts when the file is found to have released it.
func (c *Consumer) heldUntil(hold holder, now time.Time) time.Time {
	if hold.until.IsZero() {
		return now.Add(c.cfg.ClaimGrace)
	}

	return hold.until
}

// settleGroup is one kind of claim: the files that claim each name, key or flag key, and who held it.
type settleGroup struct {
	claims map[string][]*claimant
	owners func(string) (holder, bool)
	label  func(string) string
	grace  time.Duration
}

// settleClaims finds the names, API keys and public flag keys that several chosen versions claim, or that a file
// claims while another holds it, lets the holder keep each, and demotes the others. It reports whether it demoted
// anything.
func (c *Consumer) settleClaims(claimants []*claimant, now time.Time) bool {
	names := map[string][]*claimant{}
	keys := map[string][]*claimant{}
	pubs := map[string][]*claimant{}

	for _, claim := range claimants {
		vari := claim.chosen()
		if vari == nil {
			continue
		}

		names[vari.name] = append(names[vari.name], claim)

		for _, key := range vari.keys {
			keys[keyHash(key)] = append(keys[keyHash(key)], claim)
		}

		if len(vari.keys) == 0 {
			for _, flag := range vari.flagKeys {
				pubs[flag] = append(pubs[flag], claim)
			}
		}
	}

	demoted := false

	for _, group := range []settleGroup{
		{names, func(what string) (holder, bool) {
			hold, ok := c.owner[what]

			return hold, ok
		},
			func(what string) string { return "the flag set name " + strconv.Quote(what) }, c.cfg.ClaimGrace},
		{keys, func(what string) (holder, bool) {
			hold, ok := c.keyOwner[what]

			return hold, ok
		},
			func(what string) string { return "the API key " + cmdlog.RedactedValue + " (sha256 " + what[:8] + ")" },
			c.cfg.ClaimGrace},
		{pubs, func(what string) (holder, bool) {
			hold, ok := c.pubOwner[what]

			return hold, ok
		},
			func(string) string { return "a flag key of the public flag sets" }, c.cfg.ClaimGrace},
	} {
		for what, contest := range group.claims {
			hold, has := group.owners(what)
			demoted = c.settle(contest, hold, has, group.label(what), group.grace, now) || demoted
		}
	}

	for _, claim := range claimants {
		claim.step()
	}

	return demoted
}

// noteContest records a claim that several files make and nobody held: none of them is served for it.
func (c *Consumer) noteContest(contest []*claimant, label string) {
	files := make([]string, len(contest))
	for i, claim := range contest {
		files[i] = claim.unt.label
	}

	slices.Sort(files)

	c.contests[label+"\x00"+strings.Join(files, "\x00")] = Contest{
		Claim: label, Files: files, Reason: contestReason(contest, label),
	}
}

// contestReason names the files that claim one name or key, and says that none held it before.
func contestReason(contest []*claimant, label string) string {
	origins := make([]string, len(contest))
	for i, claim := range contest {
		origins[i] = claim.unt.label
	}

	slices.Sort(origins)

	return label + " is claimed by " + strings.Join(origins, " and ") + ", and none of them held it before"
}

// holderAmong is the claimant that is the file which holds the claim, nil when there is none.
func holderAmong(contest []*claimant, hold holder, has bool) *claimant {
	var winner *claimant

	for _, claim := range contest {
		if has && claim.unt.id == hold.id {
			winner = claim
		}
	}

	return winner
}

// bootstrapAmong is the claimant that is the flag set of the bootstrap file, nil when it is not in the contest.
func bootstrapAmong(contest []*claimant) *claimant {
	for _, claim := range contest {
		if claim.unt.ref == flagsource.BootstrapRef() {
			return claim
		}
	}

	return nil
}

// heldReason says that a claim is held for the file that released it.
func heldReason(label string, hold holder, until time.Time) string {
	return label + " is held for " + hold.who() + " until " + until.UTC().Format(time.RFC3339) +
		" because that file released it; the same file gets it back at once"
}

// settle decides one claim between files: the holder keeps it and the others lose it; when its file does not claim
// it, nobody gets it while it is held for that file, except in a move; and when nobody held it, nobody gets it if
// several files claim it.
//
// A move: the file that held the claim is gone in this pass, and exactly one file that was first seen in this same pass
// claims it. That file takes the claim at once. A file that existed before waits for the end of the grace period, and
// two files that appeared together get nothing.
func (c *Consumer) settle(
	contest []*claimant, hold holder, has bool, label string, grace time.Duration, now time.Time,
) bool {
	// a reservation that is over holds nothing, whether or not a pass pruned its record
	has = has && (hold.until.IsZero() || now.Before(hold.until))
	winner := winnerOf(contest, hold, has)

	until := hold.until
	if until.IsZero() {
		until = now.Add(grace)
	}

	switch {
	case winner != nil:
		demoteOthers(contest, winner, label+" is already used by "+winner.unt.label)

		return len(contest) > 1
	case has && grace > 0 && hold.until.IsZero() && c.vanished(hold.id):
		return c.move(contest, hold, label, until)
	case has && now.Before(until):
		return demoteAll(contest, heldReason(label, hold, until))
	case len(contest) > 1:
		c.noteContest(contest, label)

		return demoteAll(contest, contestReason(contest, label))
	}

	return false
}

// winnerOf is the claimant that keeps a claim: the file that holds it, or, when nobody held it, the flag set of the
// bootstrap file, which is a holder from the start (a flag set file that claims what it claims is the invalid one).
func winnerOf(contest []*claimant, hold holder, has bool) *claimant {
	winner := holderAmong(contest, hold, has)
	if winner == nil && !has {
		winner = bootstrapAmong(contest)
	}

	return winner
}

// demoteOthers demotes every claimant but the winner.
func demoteOthers(contest []*claimant, winner *claimant, reason string) {
	for _, claim := range contest {
		if claim != winner {
			claim.demote(reason)
		}
	}
}

// demoteAll demotes every claimant, and reports that it did.
func demoteAll(contest []*claimant, reason string) bool {
	for _, claim := range contest {
		claim.demote(reason)
	}

	return true
}

// vanished tells that the flag set file with this object name is not among the files of the pass.
func (c *Consumer) vanished(id string) bool {
	_, here := c.ids[id]

	return !here
}

// move settles a claim whose holder is gone in this pass.
func (c *Consumer) move(contest []*claimant, hold holder, label string, until time.Time) bool {
	var fresh []*claimant

	for _, claim := range contest {
		if claim.unt.firstPass == c.pass {
			fresh = append(fresh, claim)
		}
	}

	switch len(fresh) {
	case 1:
		for _, claim := range contest {
			if claim != fresh[0] {
				claim.demote(heldReason(label, hold, until))
			}
		}

		return len(contest) > 1
	case 0:
		for _, claim := range contest {
			claim.demote(heldReason(label, hold, until))
		}
	default:
		reason := contestReason(fresh, label)
		c.noteContest(fresh, label)

		for _, claim := range contest {
			if slices.Contains(fresh, claim) {
				claim.demote(reason)
			} else {
				claim.demote(heldReason(label, hold, until))
			}
		}
	}

	return true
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
		sum:      hex.EncodeToString(sum[:]),
		flagSets: len(col.docs),
		flags:    col.flags,
	}, nil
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
