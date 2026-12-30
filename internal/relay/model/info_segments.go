package model

// SegmentCountsInfo is the number of segments of a flag set: static (members in the document) and dynamic (members in
// a store).
type SegmentCountsInfo struct {
	// DynamicStates tells how many of the dynamic definitions are valid and how many were rejected; it is left out
	// when the flag set has no dynamic segment and no rejection.
	DynamicStates *DynamicStatesInfo `json:"dynamicStates,omitzero"`
	// UnresolvedNames are the first segment names (sorted, bounded) that flags of the flag set use and no segments
	// object of the flag set defines; Unresolved is how many there are. Names only.
	UnresolvedNames []string `json:"unresolvedNames,omitempty"`
	// Conflicts are the first (by name, at most 20) definitions that are not loaded because an earlier one holds the
	// name in the flag set; ConflictCount is how many there are. Names and files only.
	Conflicts     []SegmentConflictInfo `json:"conflicts,omitempty"`
	Static        int                   `json:"static"`
	Dynamic       int                   `json:"dynamic"`
	Unresolved    int                   `json:"unresolved,omitzero"`
	ConflictCount int                   `json:"conflictCount,omitzero"`
}

// SegmentConflictInfo is a later definition of a segment name, which is not loaded.
type SegmentConflictInfo struct {
	// Name is the name of the segment.
	Name string `json:"name"`
	// Kept is the file, as connection/key, whose definition stands.
	Kept string `json:"kept"`
	// Skipped is the file whose definition is not loaded: Kept itself for a name that one file defines twice.
	Skipped string `json:"skipped"`
}

// DynamicStatesInfo is the dynamic segments of a flag set by state. A rejected definition is one that the connections
// of the bootstrap file cannot serve (a connection that is not in the file, a store that cannot serve the mode): it is
// rejected alone, the rest of its document is applied, and it answers as a segment without a provider. The reasons are
// in the log, never in this answer.
type DynamicStatesInfo struct {
	// Snapshots is where the version of each served snapshot segment comes from, sorted by name; left out when the
	// flag set has none.
	Snapshots []SegmentVersionInfo `json:"snapshots,omitempty"`
	// Lookups lists lookup segments that have metadata from the segment writer, sorted by name; omitted otherwise.
	Lookups []SegmentVersionInfo `json:"lookups,omitempty"`
	// Valid is the number of dynamic segments that the connections can serve.
	Valid int `json:"valid"`
	// Rejected is the number of dynamic definitions that were rejected.
	Rejected int `json:"rejected"`
	// StoreError is the number of served segments, among Valid, whose store failed on the last call or whose breaker
	// is open: they answer not a member with STORE_ERROR. Healthy is the number of the others.
	StoreError int `json:"storeError"`
	// Healthy is the number of served segments, among Valid, whose store answers.
	Healthy int `json:"healthy"`
}

// SegmentBindingsInfo is the shared state of the dynamic segments: one binding serves every flag set and every
// generation that uses one segments object on one connection.
type SegmentBindingsInfo struct {
	// Snapshots is the state of the held sets (snapshot mode) of each connection.
	Snapshots []SegmentSnapshotInfo `json:"snapshots,omitempty"`
	// Lookups is the answer cache of each lookup segment, sorted by connection and name; one that flag sets share is
	// listed once.
	Lookups []SegmentLookupCacheInfo `json:"lookups,omitempty"`
	// Live is the number of bindings that the served runtime uses.
	Live int `json:"live"`
}

// SegmentSnapshotInfo counts the held sets of one connection by state: loaded, stale (the last refresh failed or the
// set is over the limit), missing (the store does not have the segment) and never loaded; Members is the total.
type SegmentSnapshotInfo struct {
	Connection  string `json:"connection"`
	Loaded      int    `json:"loaded"`
	Stale       int    `json:"stale"`
	Missing     int    `json:"missing"`
	NeverLoaded int    `json:"neverLoaded"`
	Members     int    `json:"members"`
}
