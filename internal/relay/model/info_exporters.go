package model

// ExporterInfo is the state of one exporter, as `/info` shows it. It holds names, classes and counts only: never an
// address, a secret or the text of an error.
type ExporterInfo struct {
	Name  string `json:"name"`
	Kind  string `json:"kind"`
	State string `json:"state"`
	// LastError is the class of the error of the last flush, none when it worked.
	LastError string `json:"lastError"`
	// Queued is the number of events the relay still owes the exporter.
	Queued uint64 `json:"queued"`
	// UsageLost counts the usage increments that the exporter lost for good: refused by the store for good, or sent and
	// never confirmed. Any increase is a loss of counts. The `valkey` and `redis` usage exporters tell; 0 for the others.
	UsageLost int64 `json:"usageLost"`
	// ReadOnly is true while the destination is read-only (a replica).
	ReadOnly bool `json:"readOnly"`
}
