package model

// IncrementalInfo is what an incremental store of one connection holds for each of its files. A store reads a file in
// full the first time and then only what changed since; the counts show which of the two it did, and why. It holds no
// flag content and no key.
type IncrementalInfo struct {
	// Connection is the name of the connection.
	Connection string `json:"connection"`
	// Files are the files of the store that were read at least once, sorted by name.
	Files []IncrementalFileInfo `json:"files"`
}

// IncrementalFileInfo is the state of one file of an incremental store.
type IncrementalFileInfo struct {
	// File is the name of the file (the key without its suffix).
	File string `json:"file"`
	// LastFullReason is why the last full read was made: first, noUpdateTime, backstop, reconcile or deltaUnavailable.
	LastFullReason string `json:"lastFullReason"`
	// Reason is why the file is read in full at every pass although its store offers deltas: documentsWithoutUpdateTime,
	// duplicateNames, staleUpdateTimes, indexDropped, statementRefused or statementFailing. It is empty, and left out,
	// while the file is read by deltas and for a store that gives no reason.
	Reason string `json:"reason,omitempty"`
	// FullReads and DeltaReads count the reads that were applied: the whole file, and only what changed.
	FullReads  int `json:"fullReads"`
	DeltaReads int `json:"deltaReads"`
	// FullRereads counts the times a full read went over the whole file again because its keys and its sorted set
	// disagreed (a writer between the reads, say): a count that keeps rising is a store whose keys and members differ.
	FullRereads int `json:"fullRereads"`
	// ItemsApplied counts the items that changed the state held in memory, TombstonesApplied the tombstones among them.
	ItemsApplied      int `json:"itemsApplied"`
	TombstonesApplied int `json:"tombstonesApplied"`
	// TombstonesHeld is the number of tombstones the store holds to tell a late delete from an old item.
	TombstonesHeld int `json:"tombstonesHeld"`
	// ItemsWithoutUpdate is the number of live items without an update time: while there is one, every read is a full
	// read.
	ItemsWithoutUpdate int `json:"itemsWithoutUpdate"`
	// FutureItems counts the items seen with an update time later than the clock of the store plus the overlap.
	FutureItems int `json:"futureItems"`
	// UnreadableItems is the number of items of the file that cannot be read now (a value that is not JSON, say): the
	// flag keeps the definition held, and is absent when none is held. It is back to zero once every such item is
	// repaired or deleted.
	UnreadableItems int `json:"unreadableItems"`
	// CountOffset is the constant that the count of the store differs from the live items read in full by (see
	// Unreconciled).
	CountOffset int `json:"countOffset"`
	// DeltaUnavailable is true while the store cannot answer a delta (the index it reads deltas from is missing or
	// refused): every read is then a full read, and the flags stay current at that cost.
	DeltaUnavailable bool `json:"deltaUnavailable"`
	// Unreconciled is true while the count the store gives (a sorted set, a counter) differs from the items it lists by
	// a constant, CountOffset: a member with no key, say. The flags served are the ones the store lists.
	Unreconciled bool `json:"unreconciled"`
	// StaleFullReads counts the full reads that came back older than the state the relay holds (a replica that lags, a
	// failover to a node that is behind): their older flags were not taken, and nothing was removed on their word. A
	// count that keeps rising is a store that does not catch up.
	StaleFullReads int `json:"staleFullReads"`
	// Lagging is true while the last full read was older than what the relay holds: the flags held stay served and
	// every pass reads the whole file until the store has caught up, or its state is taken after a short grace.
	Lagging bool `json:"lagging"`
	// StoreClockSupplied is true when the last read carried the clock of the store; false is the exposure to a clock
	// of the relay that differs from the one of the writers.
	StoreClockSupplied bool `json:"storeClockSupplied"`
}
