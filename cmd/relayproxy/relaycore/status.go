package relaycore

import (
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagdata"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

// FlagSourcesStatus is the status of the change source (what it did against the stores) and of the flag data (what the
// events became).
type FlagSourcesStatus struct {
	// Source is the work of the change source.
	Source flagsource.Stats `json:"source"`
	// Data is the state of the flag data.
	Data flagdata.Status `json:"data"`
}

// RequestLimitStatus is the request limit of one connection and what it refused.
type RequestLimitStatus struct {
	// Connection is the name of the connection.
	Connection string `json:"connection"`
	// MaxPerSecond is the limit of maxRequestsPerSecond.
	MaxPerSecond int `json:"maxPerSecond"`
	// Refused counts the requests that were not made because the limit was reached.
	Refused uint64 `json:"refused"`
}

// WorkStats is the work the relay does besides serving, read at scrape time by the metrics and by nothing on the path
// of a probe: it takes locks and walks caches that [Core.Status] does not.
type WorkStats struct {
	// StateWriter is the work of the writer of the cache directory; zero when there is no cache directory.
	StateWriter StateWriterStats `json:"stateWriter"`
	// Evaluation is the view of the caches of the evaluation service that every flag set shares: the queries it
	// compiled and parsed, and what it keeps. Reading it takes no part in an evaluation.
	Evaluation flagdef.Stats `json:"evaluation"`
	// RefreshWaiting is the number of refresh calls that wait for the pass of the change source.
	RefreshWaiting int `json:"refreshWaiting"`
}
