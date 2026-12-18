package redisproto

import (
	"maps"
	"slices"
	"strings"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

// MaxInitProbes is the most namespaces that Init probes, the set and the keys layouts together: a provider with
// segments in more namespaces checks the first MaxInitProbes of them by name, so startup stays one small pipeline.
const MaxInitProbes = 16

// ProbeID is the id that the probes of Init look up.
const ProbeID = "init-probe"

// Command names of the snapshot reads, as the providers send them.
const (
	CommandGet   = "GET"
	CommandSScan = "SSCAN"
	// CommandHMGet reads fields of the metadata hash of a segment.
	CommandHMGet = "HMGET"
)

// ProbeKeys returns the keys that Init probes. A namespace is the key of a set up to its hash tag, or the prefix of
// the member keys. Each distinct namespace is probed once, with the key of its first segment by name, and at most
// MaxInitProbes namespaces are probed (the first ones by namespace and name), sets and keys layouts each. The
// segments carry their layout and key already (no empty layout, no empty key).
func ProbeKeys(segs map[string]SegmentOptions) ([]string, []string) {
	var sets, members []string

	seen := map[string]bool{}
	names := slices.Sorted(maps.Keys(segs))

	// the first namespace of each class (the layout, and for a set its missing key rule) goes first, so that the cap
	// never leaves a class without a probe; the other namespaces follow by name
	for _, pass := range []bool{true, false} {
		for _, name := range names {
			cfg := segs[name]
			namespace, probe, class := probeOf(&cfg)
			id := string(cfg.Layout) + "|" + namespace + "|" + class

			if seen[id] || len(sets)+len(members) >= MaxInitProbes || pass && seen[class] {
				continue
			}

			seen[id], seen[class] = true, true

			if slices.Contains(sets, probe) || slices.Contains(members, probe) {
				continue // the same key under two rules is probed once
			}

			if cfg.Layout == segment.LayoutKeys {
				members = append(members, probe)
			} else {
				sets = append(sets, probe)
			}
		}
	}

	return sets, members
}

// probeOf is the namespace of a segment, the key that Init probes for it, and its class: the layout, and for a set the
// rule for a missing key (only a set that says unknown has its key checked).
func probeOf(cfg *SegmentOptions) (string, string, string) {
	if cfg.Layout == segment.LayoutKeys {
		return cfg.Key, cfg.Key + ProbeID, string(segment.LayoutKeys)
	}

	namespace := cfg.Key
	if tag := strings.IndexByte(cfg.Key, '{'); tag >= 0 {
		namespace = cfg.Key[:tag]
	}

	return namespace, cfg.Key, string(cfg.Layout) + "|" + string(cfg.MissingKey)
}

// SnapshotProbe is one probe of the snapshot mode: the command, its key and the name that an error of Init gives.
type SnapshotProbe struct {
	Name string
	Key  string
}

// SnapshotProbes returns the probes of the snapshot mode, each key once, at most budget of them: SSCAN of the set of
// each segment that is configured for the snapshot, GET of its version key. The segments are taken by name.
func SnapshotProbes(segs map[string]SegmentOptions, budget int) []SnapshotProbe {
	var probes []SnapshotProbe

	seen := map[SnapshotProbe]bool{}
	add := func(probe SnapshotProbe) {
		if !seen[probe] && len(probes) < budget {
			seen[probe] = true
			probes = append(probes, probe)
		}
	}

	for _, name := range slices.Sorted(maps.Keys(segs)) {
		cfg := segs[name]
		if !cfg.Snapshot {
			continue
		}

		if cfg.Layout == segment.LayoutSet {
			add(SnapshotProbe{Name: CommandSScan, Key: cfg.Key})
		}

		if cfg.VersionKey != "" {
			add(SnapshotProbe{Name: CommandGet, Key: cfg.VersionKey})
		}
	}

	return probes
}

// PlanProbes splits the cap of MaxInitProbes between the probes of Init: the snapshot probes come first, so a provider
// with many lookup namespaces cannot crowd out the permission check of a snapshot segment, and the lookup probes take
// what is left, at least one when there is a lookup namespace.
func PlanProbes(
	probeSets, probeKeys []string, segs map[string]SegmentOptions,
) ([]string, []string, []SnapshotProbe) {
	// a lookup probe always runs: it detects the script commands; a set of each missing key rule keeps its place, so
	// that the probe of the sets that check their key is never crowded out
	rules := map[string]bool{}

	for _, cfg := range segs {
		if cfg.Layout != segment.LayoutKeys {
			rules[string(cfg.MissingKey)] = true
		}
	}

	reserved := max(min(len(probeSets)+len(probeKeys), 1), min(len(probeSets), len(rules)))
	snaps := SnapshotProbes(segs, MaxInitProbes-reserved)
	room := MaxInitProbes - len(snaps)
	sets := probeSets[:min(len(probeSets), room)]
	keys := probeKeys[:min(len(probeKeys), room-len(sets))]

	return sets, keys, snaps
}
