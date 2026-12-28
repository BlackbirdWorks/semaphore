package corehttp

import (
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/blackbirdworks/semaphore/internal/cachestate"
	"github.com/blackbirdworks/semaphore/internal/eventaccel"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
)

const (
	kindManifest         = "manifest"
	maxUnknownFieldPaths = 10
)

// monitoring answers the health, the info and the probe endpoints from a core.
type monitoring struct {
	*Readiness

	holder *flagruntime.Holder
}

// path is the unknown field path "object/path" of an object, kept in two parts so that no string is built for it.
type path struct{ object, field string }

// Probes returns the readiness of the core, which serves /readyz and /startupz.
func (m monitoring) Probes() service.Probes {
	return service.Probes{Ready: m.Readiness.Ready, Started: m.Readiness.Started, Live: m.Readiness.Live}
}

// Health reports that the server is initialized. It is liveness: it never fails.
func (monitoring) Health() model.HealthResponse { return model.HealthResponse{Initialized: true} }

// Info lists the flag sets with the date of their last change (the fields of v1) and the state of the runtime. It
// works with zero flag sets.
func (m monitoring) Info() (model.InfoResponse, error) {
	current := m.holder.Load()
	dates := make(map[string]time.Time, len(current.FlagSets))

	var latest time.Time

	for name, set := range current.FlagSets {
		dates[name] = set.ModifiedAt
		if set.ModifiedAt.After(latest) {
			latest = set.ModifiedAt
		}
	}

	status := m.src.Status()
	cfg := configInfo(&status)

	addSegmentInfo(&cfg, &status.Segments)

	return model.InfoResponse{
		Flagsets:           dates,
		LatestCacheRefresh: &latest,
		Config:             &cfg,
		OpenTelemetry:      nil,
		Listeners:          nil,
	}, nil
}

func configInfo(status *relaycore.Status) model.ConfigInfo {
	info := model.ConfigInfo{
		Reloads: map[string]uint64{
			string(flagruntime.OutcomeApplied):  status.Reloads.Applied,
			string(flagruntime.OutcomeRejected): status.Reloads.Rejected,
			string(flagruntime.OutcomeIgnored):  status.Reloads.Ignored,
		},
		FlagSets: []model.FlagSetInfo{}, Objects: []model.ObjectInfo{}, Withdrawn: []model.WithdrawnInfo{},
		PendingRestart: []string{},
		Public:         model.PublicInfo{Sets: []string{}, Flags: 0, Present: false},
		Staleness:      staleness(status),
		State:          stateInfo(&status.Source.State),
	}

	info.FlagSources = flagSourceInfo(&status.FlagSources)
	info.RequestLimits = requestLimitInfo(status.RequestLimits)
	info.KubernetesWatches = kubernetesWatchInfo(status.KubernetesWatches)
	info.MongoDBWatches = mongoDBWatchInfo(status.MongoDBWatches)
	info.Incremental = incrementalInfo(status.Incremental)
	info.EventAccelerator = acceleratorInfo(status.Accelerator)
	info.Exporters = exporterInfo(status.Events.Exporters)
	info.LastReload = roundInfo(status.Reloads.LastRound)
	info.LastApplied = roundInfo(status.Reloads.LastApplied)
	info.UnknownFields = UnknownFieldsInfo(status)

	if status.Reloads.LastRejected != nil {
		rejected := roundInfo(status.Reloads.LastRejected)
		info.LastRejected = &rejected
	}

	current := status.Source.Runtime
	if current == nil {
		return info
	}

	info.Generation, info.Snapshot = current.Generation, current.Snapshot
	info.DisabledAdminKeys = current.DisabledAdminKeys
	info.PendingRestart = append(info.PendingRestart, current.PendingRestart...)

	if public := current.Public; public != nil {
		info.Public = model.PublicInfo{Present: public.Present, Flags: public.Flags, Sets: slices.Clone(public.Sets)}
	}

	referenced := map[string]struct{}{}

	for _, set := range current.FlagSets {
		info.FlagSets = append(info.FlagSets, flagSetInfo(set))

		for _, source := range set.Sources {
			referenced[source] = struct{}{}
		}
	}

	for _, obj := range current.Objects {
		info.Objects = append(info.Objects, objectInfo(obj))

		// only the objects that a flag set serves from count: a restart loses nothing of the others
		if _, used := referenced[obj.Name]; used {
			info.State.KeptFlags += keptFlags(obj)
		}
	}

	for _, w := range current.Withdrawn {
		info.Withdrawn = append(info.Withdrawn, model.WithdrawnInfo{Name: w.Name, Generation: w.Generation})
	}

	slices.SortFunc(info.FlagSets, func(a, b model.FlagSetInfo) int { return strings.Compare(a.Name, b.Name) })
	slices.SortFunc(info.Objects, func(a, b model.ObjectInfo) int { return strings.Compare(a.Name, b.Name) })

	return info
}

// acceleratorInfo is the state of the event accelerator for /info, nil when there is none.
func acceleratorInfo(status *eventaccel.Status) *model.EventAcceleratorInfo {
	if status == nil {
		return nil
	}

	out := &model.EventAcceleratorInfo{
		State: status.State, Messages: status.Messages, Polls: status.Polls, ReceiveErrors: status.ReceiveErrors,
		DeleteErrors:       status.DeleteErrors,
		MinIntervalSeconds: status.MinInterval.Seconds(),
	}

	if !status.LastMessage.IsZero() {
		last := status.LastMessage
		out.LastMessage = &last
	}

	if !status.LastDeleteError.IsZero() {
		last := status.LastDeleteError
		out.LastDeleteError = &last
	}

	return out
}

// UnknownFieldsInfo summarises the unknown fields of the served documents by kind: the count and at most ten paths.
func UnknownFieldsInfo(status *relaycore.Status) []model.UnknownFieldsInfo {
	byKind := map[string]*model.UnknownFieldsInfo{}

	if status.Source.Runtime != nil {
		collectObjectUnknownFields(byKind, status.Source.Runtime.Objects)
	}

	if len(byKind) == 0 {
		return nil
	}

	out := make([]model.UnknownFieldsInfo, 0, len(byKind))
	for _, kind := range slices.Sorted(maps.Keys(byKind)) {
		out = append(out, *byKind[kind])
	}

	return out
}

func (p path) String() string { return p.object + "/" + p.field }

// byteAt returns the byte i of object+"/"+field and whether there is one.
func (p path) byteAt(i int) (byte, bool) {
	switch {
	case i < len(p.object):
		return p.object[i], true
	case i == len(p.object):
		return '/', true
	case i-len(p.object) <= len(p.field):
		return p.field[i-len(p.object)-1], true
	}

	return 0, false
}

// compare orders two paths as the strings they stand for.
func (p path) compare(other path) int {
	for i := 0; ; i++ {
		mine, haveMine := p.byteAt(i)
		theirs, haveTheirs := other.byteAt(i)

		switch {
		case !haveMine && !haveTheirs:
			return 0
		case !haveMine:
			return -1
		case !haveTheirs:
			return 1
		case mine != theirs:
			return int(mine) - int(theirs)
		}
	}
}

// collectObjectUnknownFields adds the unknown fields of the objects to byKind. The paths are "object/path": the entry
// keeps the ten smallest of them as strings, sorted (so object "a-b" is before object "a": "-" sorts before "/").
// It never holds more than ten paths per kind and builds no string before the end, so the work and the allocations
// do not grow with the number of objects. The result does not depend on the order of the map.
func collectObjectUnknownFields(
	byKind map[string]*model.UnknownFieldsInfo, objects map[string]*flagruntime.ObjectStatus,
) {
	smallest := map[string][]path{}

	for _, obj := range objects {
		if obj.UnknownFields == 0 {
			continue
		}

		entry := byKind[obj.Kind]
		if entry == nil {
			entry = &model.UnknownFieldsInfo{Kind: obj.Kind}
			byKind[obj.Kind] = entry
			smallest[obj.Kind] = make([]path, 0, maxUnknownFieldPaths)
		}

		entry.Count += obj.UnknownFields

		for _, field := range obj.UnknownFieldPaths {
			smallest[obj.Kind] = keepSmallest(smallest[obj.Kind], path{object: obj.Name, field: field})
		}
	}

	for kind, paths := range smallest {
		fields := byKind[kind].Fields

		for _, p := range paths {
			fields = append(fields, p.String())
		}

		slices.Sort(fields)

		byKind[kind].Fields = fields[:min(len(fields), maxUnknownFieldPaths)]
	}
}

// keepSmallest inserts entry into the sorted list of at most ten paths when it is among the ten smallest.
func keepSmallest(paths []path, entry path) []path {
	full := len(paths) >= maxUnknownFieldPaths
	if full && entry.compare(paths[len(paths)-1]) >= 0 {
		return paths
	}

	pos, _ := slices.BinarySearchFunc(paths, entry, path.compare)
	if full {
		paths = paths[:len(paths)-1]
	}

	return slices.Insert(paths, pos, entry)
}

func stateInfo(state *cachestate.StateStatus) model.StateInfo {
	return model.StateInfo{
		Enabled: state.Enabled, LastSaveError: state.LastSaveError, Saves: state.Saves, SaveErrors: state.SaveErrors,
	}
}

// keptFlags counts the rejected flags of the object that keep serving an earlier definition.
func keptFlags(obj *flagruntime.ObjectStatus) int {
	kept := 0

	for _, rejection := range obj.Rejected {
		if rejection.Kept {
			kept++
		}
	}

	return kept
}

func roundInfo(round *relaycore.RoundSummary) model.ReloadInfo {
	if round == nil {
		return model.ReloadInfo{At: nil, Outcome: "", Code: "", Generation: 0}
	}

	at := round.At

	return model.ReloadInfo{At: &at, Outcome: round.Outcome, Code: round.Code, Generation: round.Generation}
}

func staleness(status *relaycore.Status) model.StalenessInfo {
	var out model.StalenessInfo

	if sync := status.FlagSources.Source.LastPass; !sync.IsZero() {
		out.LastConfirmed = &sync
		out.AgeSeconds = ageSeconds(status.FlagSources.Source.LastPassAt, sync)
	}

	if ok := status.Reloads.LastSuccess; !ok.IsZero() {
		out.LastSuccessfulReload = &ok
	}

	return out
}

func flagSetInfo(set *flagruntime.FlagSetStatus) model.FlagSetInfo {
	out := model.FlagSetInfo{
		Name: set.Name, State: setLabel(set.State), Problems: []model.ProblemInfo{},
		Flags: set.Flags, APIKeys: set.APIKeys, Rejected: set.Rejected,
	}

	if set.Segments != nil {
		out.Segments = segmentCountsInfo(set.Segments)
	}

	for _, p := range set.Problems {
		out.Problems = append(out.Problems, model.ProblemInfo{Code: string(p.Code), Subject: p.Subject})
	}

	return out
}

func segmentCountsInfo(counts *flagruntime.SegmentCounts) *model.SegmentCountsInfo {
	out := &model.SegmentCountsInfo{
		Static: counts.Static, Dynamic: counts.Dynamic, Unresolved: counts.Unresolved,
		UnresolvedNames: counts.UnresolvedNames, ConflictCount: counts.ConflictCount,
	}

	for _, conflict := range counts.Conflicts {
		out.Conflicts = append(out.Conflicts, model.SegmentConflictInfo(conflict))
	}

	if counts.Dynamic > 0 {
		out.DynamicStates = &model.DynamicStatesInfo{
			Valid: counts.Dynamic - counts.RejectedDefinitions, Rejected: counts.RejectedDefinitions,
		}
	}

	return out
}

func objectInfo(obj *flagruntime.ObjectStatus) model.ObjectInfo {
	// the listed checksum equals the held one when the object is ok; for the other states (invalid, pending) the
	// status does not carry it
	want := ""
	if obj.State == flagruntime.ObjectOK {
		want = obj.Checksum
	}

	return model.ObjectInfo{
		Name: obj.Name, Kind: obj.Kind, State: string(obj.State), Reason: "",
		ChecksumHeld: obj.Checksum, ChecksumListed: want, Flags: obj.Flags, Rejected: len(obj.Rejected),
		Kept: keptFlags(obj), Warnings: len(obj.Warnings),
	}
}

// flagSourceInfo maps the status of the change source and of the flag data: the computed content is listed here,
// without any content of the files.
func flagSourceInfo(status *relaycore.FlagSourcesStatus) *model.FlagSourceInfo {
	data, pass := &status.Data, &status.Source

	out := &model.FlagSourceInfo{
		ContentChecksum: data.ContentChecksum, LastError: pass.LastError, Generation: data.Generation,
		Passes: pass.Passes, PassesSeen: data.PassesSeen, Failures: pass.Failures + data.Failures,
		FlagSets: data.FlagSets, Flags: data.Flags, InvalidCount: max(data.InvalidCount, len(data.Invalid)),
		SlowReads: pass.SlowReads, SlowObjects: pass.SlowObjects,
		Objects: []model.FlagSourceObjectInfo{}, Invalid: []model.FlagSourceInvalidInfo{},
	}

	lastAt := pass.LastErrorAt

	if out.LastError == "" {
		out.LastError, lastAt = data.LastError, data.LastErrorAt
	}

	if !pass.LastPass.IsZero() {
		out.LastPass = &pass.LastPass
	}

	if !lastAt.IsZero() {
		out.LastErrorAt = &lastAt
	}

	for i := range data.Objects {
		obj := &data.Objects[i]
		out.Objects = append(out.Objects, model.FlagSourceObjectInfo{
			Name: obj.Name, Kind: obj.Kind, Connection: obj.Connection, Key: obj.Key,
			Checksum: obj.Checksum.Value, Size: obj.Size,
		})
	}

	for _, p := range data.Invalid {
		out.Invalid = append(
			out.Invalid,
			model.FlagSourceInvalidInfo{File: p.File, Reason: p.Reason, KeptPrevious: p.KeptPrevious},
		)
	}

	out.WaitingFor, out.StartTimedOut = data.Waiting, data.StartTimedOut
	out.RestoredUnconfirmed, out.StartClaimMoves = data.Unconfirmed, data.ClaimMoves

	for _, inc := range data.Incomplete {
		out.IncompleteSources = append(out.IncompleteSources, model.FlagSourceIncompleteInfo(inc))
	}

	return out
}

// requestLimitInfo is the request limits of the connections as /info shows them.
func requestLimitInfo(limits []relaycore.RequestLimitStatus) []model.RequestLimitInfo {
	out := make([]model.RequestLimitInfo, 0, len(limits))

	for _, limit := range limits {
		out = append(out, model.RequestLimitInfo(limit))
	}

	return out
}

// mongoDBWatchInfo is the watches of the mongodb connections as /info shows them.
func mongoDBWatchInfo(watches []relaycore.MongoDBWatchStatus) []model.MongoDBWatchInfo {
	out := make([]model.MongoDBWatchInfo, 0, len(watches))

	for _, one := range watches {
		out = append(out, model.MongoDBWatchInfo{
			Connection: one.Connection, State: one.Watch.State, Reason: one.Watch.Reason, Since: one.Watch.Since,
			Events: one.Watch.Events, Streams: one.Watch.Streams, Received: one.Watch.Received,
			InsecureTLS: one.InsecureTLS,
		})
	}

	return out
}

// kubernetesWatchInfo is the watches of the ConfigMap connections as /info shows them.
func kubernetesWatchInfo(watches []relaycore.KubernetesWatchStatus) []model.KubernetesWatchInfo {
	out := make([]model.KubernetesWatchInfo, 0, len(watches))

	for _, one := range watches {
		out = append(out, model.KubernetesWatchInfo{
			Connection:  one.Connection,
			State:       one.Watch.State,
			Reason:      one.Watch.Reason,
			Since:       one.Watch.Since,
			Events:      one.Watch.Events,
			Streams:     one.Watch.Streams,
			StaleReads:  one.Watch.StaleReads,
			InsecureTLS: one.InsecureTLS,
		})
	}

	return out
}

// incrementalInfo is the files of the incremental stores as /info shows them.
func incrementalInfo(stores []relaycore.IncrementalStatus) []model.IncrementalInfo {
	out := make([]model.IncrementalInfo, 0, len(stores))

	for _, one := range stores {
		out = append(out, model.IncrementalInfo{Connection: one.Connection, Files: one.Files})
	}

	return out
}

func exporterInfo(exporters []events.ExporterStatus) []model.ExporterInfo {
	out := make([]model.ExporterInfo, 0, len(exporters))

	for i := range exporters {
		exp := &exporters[i]
		out = append(out, model.ExporterInfo{
			Name: exp.Name, Kind: exp.Kind, State: exp.State, LastError: string(exp.LastError), Queued: exp.Queued,
			UsageLost: exp.UsageLost, ReadOnly: exp.ReadOnly,
		})
	}

	return out
}
